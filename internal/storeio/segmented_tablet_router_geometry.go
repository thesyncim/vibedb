package storeio

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/vjw1"
)

// ValidateSegmentedTabletRouterLeafGeometry validates the identity-independent
// portion of a complete tablet rebuild before a write transaction allocates a
// page. It covers the local-ID namespace, lexical order, anchor-page count,
// compressed anchor fence arenas, and the root's anchor-floor arena.
//
// PageRef identity is intentionally excluded: structural callers invoke this
// preflight before the replacement leaves and anchors have physical handles.
// EncodeSegmentedTabletRouter performs the complete identity validation once
// those handles exist.

func validateSegmentedTabletRouterLeafIdentities(leaves []SegmentedTabletRouterLeaf) error {
	if len(leaves) == 0 ||
		len(leaves) > TabletLocalIdentityLocalCount ||
		len(leaves) > SegmentedTabletRouterMaxPages*SegmentedTabletRouterRowsPerPage ||
		len(leaves[0].Fence) != 0 {
		return fmt.Errorf(
			"%w: segmented router leaf geometry", ErrInvalidWrite,
		)
	}
	var used [TabletLocalIdentityLocalCount / 64]uint64
	for rank := range leaves {
		leaf := &leaves[rank]
		if leaf.LocalID >= TabletLocalIdentityLocalCount ||
			rank != 0 && (len(leaf.Fence) == 0 ||
				bytes.Compare(leaves[rank-1].Fence, leaf.Fence) >= 0) {
			return fmt.Errorf(
				"%w: non-canonical leaf at rank %d", ErrInvalidWrite, rank,
			)
		}
		word, bit := leaf.LocalID>>6, uint64(1)<<(leaf.LocalID&63)
		if used[word]&bit != 0 {
			return fmt.Errorf("%w: duplicate LocalID", ErrInvalidWrite)
		}
		used[word] |= bit
	}

	return nil
}

// PlanSegmentedTabletRouterAnchors packs lexical leaf fences by both encoded
// bytes and row slots. The returned ends are exclusive leaf offsets. Existing
// full pages retain their encoding; incompressible fences use another existing
// anchor ID rather than failing below the tablet's physical capacity.
func PlanSegmentedTabletRouterAnchors(leaves []SegmentedTabletRouterLeaf) (ends [SegmentedTabletRouterMaxPages]int, count int, err error) {
	if err := validateSegmentedTabletRouterLeafIdentities(leaves); err != nil {
		return ends, 0, err
	}
	return planSegmentedTabletRouterAnchors(leaves)
}

func planSegmentedTabletRouterAnchors(leaves []SegmentedTabletRouterLeaf) (ends [SegmentedTabletRouterMaxPages]int, count int, err error) {
	rootKeyBytes := 0
	for first := 0; first < len(leaves); {
		if count == len(ends) {
			return ends, 0, fmt.Errorf("%w: anchor page count", ErrSegmentedTabletRouterNoSpace)
		}
		last := min(first+SegmentedTabletRouterRowsPerPage, len(leaves))
		if fitErr := validateSegmentedTabletAnchorFenceGeometry(leaves[first:last]); fitErr != nil {
			if !errors.Is(fitErr, ErrSegmentedTabletRouterNoSpace) {
				return ends, 0, fitErr
			}
			lo, hi := first+1, last
			if err := validateSegmentedTabletAnchorFenceGeometry(leaves[first:lo]); err != nil {
				return ends, 0, err
			}
			for lo+1 < hi {
				mid := lo + (hi-lo)/2
				if err := validateSegmentedTabletAnchorFenceGeometry(leaves[first:mid]); err == nil {
					lo = mid
				} else if errors.Is(err, ErrSegmentedTabletRouterNoSpace) {
					hi = mid
				} else {
					return ends, 0, err
				}
			}
			last = lo
		}
		rootKeyBytes += len(leaves[first].Fence)
		if rootKeyBytes > segmentedTabletRouterRootTrailerAt-
			segmentedTabletRouterRootKeysAt {
			return ends, 0, fmt.Errorf(
				"%w: root fence arena", ErrSegmentedTabletRouterNoSpace,
			)
		}
		ends[count] = last
		count++
		first = last
	}
	return ends, count, nil
}

// TabletFencePages follows how the fences of one tablet pack into anchor pages
// while leaves are added. It lets a writer that keeps splitting leaves skip the
// exact planner, whose cost grows with the tablet.
//
// It counts only the prefix that all fences of a page share, so its pages take
// at least the bytes of the encoded ones.
type TabletFencePages struct {
	pages   [SegmentedTabletRouterMaxPages]tabletFencePage
	count   int
	longest int
	fits    bool
}

type tabletFencePage struct {
	first               []byte
	rows, bytes, common int
}

// add accounts for one more fence and reports whether the page holds it.
func (p *tabletFencePage) add(fence []byte, mostRows int) bool {
	shared := min(p.common, vjw1.CommonPrefix(p.first, fence))
	rows, bytes := p.rows+1, p.bytes+1+len(fence)
	if rows > mostRows || bytes-rows*shared > segmentedTabletRouterAnchorKeyCapacity-shared {
		return false
	}
	p.rows, p.bytes, p.common = rows, bytes, shared
	return true
}

// Plan packs the leaves, which are in key order. It spreads them over all pages
// when they fit that way, so that each page has room for more.
func (t *TabletFencePages) Plan(leaves []SegmentedTabletRouterLeaf) {
	even := len(leaves)/SegmentedTabletRouterMaxPages + 1
	if t.plan(leaves, min(even, SegmentedTabletRouterRowsPerPage)); !t.fits {
		t.plan(leaves, SegmentedTabletRouterRowsPerPage)
	}
}

func (t *TabletFencePages) plan(leaves []SegmentedTabletRouterLeaf, mostRows int) {
	*t = TabletFencePages{}
	for i := range leaves {
		fence := leaves[i].Fence
		t.longest = max(t.longest, len(fence))
		if t.count != 0 && t.pages[t.count-1].add(fence, mostRows) {
			continue
		}
		if t.count == len(t.pages) {
			return
		}
		t.pages[t.count] = tabletFencePage{
			first: bytes.Clone(fence), rows: 1, bytes: 1 + len(fence), common: len(fence),
		}
		t.count++
	}
	t.fits = t.count != 0 && len(leaves) <= TabletLocalIdentityLocalCount
}

// Add accounts for a new fence between those of the tablet.
func (t *TabletFencePages) Add(fence []byte) {
	if !t.fits {
		return
	}
	at := t.count - 1
	for at > 0 && bytes.Compare(fence, t.pages[at].first) < 0 {
		at--
	}
	t.longest = max(t.longest, len(fence))
	t.fits = t.pages[at].add(fence, SegmentedTabletRouterRowsPerPage)
}

// Fits reports true only when the exact planner accepts the tablet's fences.
// False means that Plan has to run again, or that the tablet is full.
func (t *TabletFencePages) Fits() bool {
	const rootFences = segmentedTabletRouterRootTrailerAt - segmentedTabletRouterRootKeysAt
	return t.fits && t.longest <= 255 && t.longest*SegmentedTabletRouterMaxPages <= rootFences
}

// TabletFitsCuts reports whether a tablet has room for its leaves after some of
// them are cut. cut returns the leaves that the leaf at rank turns into at most,
// and the longest fence between them. The fences are not known yet, but each lies
// between that leaf's fence and the next one, and so shares their prefix.
//
// It packs pages as the exact planner does, but counts only the prefix that all
// fences of a page share. Fewer or shorter fences never need more pages.
func TabletFitsCuts(leaves []SegmentedTabletRouterLeaf, cut func(rank int) (leaves, longest int)) bool {
	const rootFences = segmentedTabletRouterRootTrailerAt - segmentedTabletRouterRootKeysAt
	var first []byte // fence that the page's others are compared with
	pages, rows, bytes, common, root, total := 0, 0, 0, 0, 0, 0
	add := func(fence []byte, length, shared int) bool {
		total++
		if rows != 0 {
			shared = min(shared, common, vjw1.CommonPrefix(first, fence))
			rows, bytes = rows+1, bytes+1+length
			if rows <= SegmentedTabletRouterRowsPerPage &&
				bytes-rows*shared <= segmentedTabletRouterAnchorKeyCapacity-shared {
				common = shared
				return true
			}
			shared = length
		}
		pages, rows, bytes, root = pages+1, 1, 1+length, root+length
		first, common = fence, min(shared, 255)
		return length <= 255 && 1+length <= segmentedTabletRouterAnchorKeyCapacity
	}
	for rank := range leaves {
		fence := leaves[rank].Fence
		if !add(fence, len(fence), len(fence)) {
			return false
		}
		more, longest := cut(rank)
		if more <= 1 {
			continue
		}
		shared := 0
		if rank+1 < len(leaves) {
			shared = vjw1.CommonPrefix(fence, leaves[rank+1].Fence)
		}
		for range more - 1 {
			if !add(fence, max(longest, shared), shared) {
				return false
			}
			common = min(common, shared)
		}
	}
	return pages <= SegmentedTabletRouterMaxPages && root <= rootFences && total <= TabletLocalIdentityLocalCount
}

// validateSegmentedTabletAnchorFenceGeometry mirrors the exact fence-byte
// arithmetic in segmentedTabletRouterEncodeAnchor. Keeping it beside the
// public preflight makes the allocation boundary explicit while the encoder
// remains the final authority over the resulting bytes.
func validateSegmentedTabletAnchorFenceGeometry(
	leaves []SegmentedTabletRouterLeaf,
) error {
	return validateSegmentedTabletAnchorFenceGeometryAt(
		len(leaves),
		func(rank int) segmentedTabletRouterFence {
			return segmentedTabletRouterFence{a: leaves[rank].Fence}
		},
	)
}

// validateSegmentedTabletAnchorFenceGeometryAt is the shared byte-capacity
// oracle for initial packing and localized edits. The callback form lets an
// admitted, prefix-compressed anchor qualify one prospective row without
// flattening or allocating its existing fences.
func validateSegmentedTabletAnchorFenceGeometryAt(
	count int,
	fenceAt func(int) segmentedTabletRouterFence,
) error {
	if count == 0 || count > SegmentedTabletRouterRowsPerPage || fenceAt == nil {
		return fmt.Errorf("%w: anchor leaf count", ErrInvalidWrite)
	}
	first := fenceAt(0)
	common := first.length()
	for rank := 1; rank < count; rank++ {
		common = min(
			common,
			segmentedTabletRouterFencePrefix(first, fenceAt(rank)),
		)
	}
	common = min(common, 255)
	keyAt := common
	var restart segmentedTabletRouterFence
	for rank := range count {
		fence := fenceAt(rank)
		shared := 0
		if rank%segmentedTabletRouterRestart == 0 {
			restart = fence
		} else {
			shared = segmentedTabletRouterFencePrefix(restart, fence) - common
			shared = max(0, shared)
		}
		suffix := fence.length() - common - shared
		if shared > 255 || suffix < 0 || suffix > 255 ||
			keyAt+1+suffix > segmentedTabletRouterAnchorKeyCapacity {
			return fmt.Errorf(
				"%w: compressed anchor fence arena",
				ErrSegmentedTabletRouterNoSpace,
			)
		}
		keyAt += 1 + suffix
	}
	return nil
}
