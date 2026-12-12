package distribution

import "slices"

// DestinationSet is a mapper's explicit output: zero or more first-class
// points and zero or more half-open ranges. Points are never encoded as
// [point, successor(point)), so the maximum keyspace point carries no overflow.
type DestinationSet struct {
	Points []KeyspacePoint
	Ranges []KeyRange
}

func compareRanges(a, b KeyRange) int {
	if c := ComparePoints(a.Start, b.Start); c != 0 {
		return c
	}
	return compareEnds(a.End, b.End)
}

// normalizeInPlace canonicalizes d's slices in place with zero allocations.
func (d *DestinationSet) normalizeInPlace() error {
	ranges := d.Ranges
	for i := range ranges {
		if !ranges[i].Valid() {
			return &DestinationError{Reason: "range start is not below its end"}
		}
	}
	if len(ranges) > 1 {
		slices.SortFunc(ranges, compareRanges)
		w := 0
		for i := 1; i < len(ranges); i++ {
			r := ranges[i]
			if pointAtOrBelowEnd(r.Start, ranges[w].End) {
				ranges[w].End = maxEnd(ranges[w].End, r.End)
				continue
			}
			w++
			ranges[w] = r
		}
		ranges = ranges[:w+1]
	}
	d.Ranges = ranges

	points := d.Points
	if len(points) > 1 {
		slices.SortFunc(points, ComparePoints)
	}
	if len(points) > 0 {
		w := 0
		ri := 0
		var prev KeyspacePoint
		havePrev := false
		for _, p := range points {
			if havePrev && p == prev {
				continue // exact duplicate
			}
			prev, havePrev = p, true
			for ri < len(ranges) && !pointBelowEnd(p, ranges[ri].End) {
				ri++
			}
			if ri < len(ranges) && ComparePoints(ranges[ri].Start, p) <= 0 {
				continue // covered by a range
			}
			points[w] = p
			w++
		}
		points = points[:w]
	}
	d.Points = points
	return nil
}

// Normalize returns a deterministic canonical form of d without mutating the
// receiver: points sorted and exact-deduplicated, ranges sorted and merged
// across overlap and adjacency, and points already covered by a range dropped.
// It reports a *DestinationError (matching ErrInvalidDestination) for a
// malformed range. The fixed 8-byte profile is inherent in the element types
// and preserved.
func (d DestinationSet) Normalize() (DestinationSet, error) {
	out := DestinationSet{
		Points: slices.Clone(d.Points),
		Ranges: slices.Clone(d.Ranges),
	}
	if err := out.normalizeInPlace(); err != nil {
		return DestinationSet{}, err
	}
	if len(out.Points) == 0 {
		out.Points = nil
	}
	if len(out.Ranges) == 0 {
		out.Ranges = nil
	}
	return out, nil
}

// NormalizeInto canonicalizes d like [DestinationSet.Normalize] without
// mutating d, reusing pointScratch and rangeScratch when their capacities are
// sufficient so normalization performs zero allocations.
func (d DestinationSet) NormalizeInto(
	pointScratch []KeyspacePoint,
	rangeScratch []KeyRange,
) (DestinationSet, error) {
	var out DestinationSet
	if len(d.Points) > 0 {
		if cap(pointScratch) >= len(d.Points) {
			out.Points = pointScratch[:len(d.Points)]
		} else {
			out.Points = make([]KeyspacePoint, len(d.Points))
		}
		copy(out.Points, d.Points)
	} else {
		out.Points = pointScratch[:0]
	}
	if len(d.Ranges) > 0 {
		if cap(rangeScratch) >= len(d.Ranges) {
			out.Ranges = rangeScratch[:len(d.Ranges)]
		} else {
			out.Ranges = make([]KeyRange, len(d.Ranges))
		}
		copy(out.Ranges, d.Ranges)
	} else {
		out.Ranges = rangeScratch[:0]
	}
	if err := out.normalizeInPlace(); err != nil {
		return DestinationSet{}, err
	}
	return out, nil
}
