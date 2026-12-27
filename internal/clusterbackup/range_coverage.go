package clusterbackup

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
)

// RangeCoverageIssue describes a single gap, overlap, or invalid shard range
// discovered by VerifyRangeCoverage.
type RangeCoverageIssue struct {
	Kind   string
	Detail string
}

// VerifyRangeCoverage validates that groups' OwnedRange intervals cover the
// full [0, Max) keyspace without gaps or partial overlaps.
func VerifyRangeCoverage(groups []GroupCut, strictSingleKeyspace bool) []RangeCoverageIssue {
	if len(groups) == 0 {
		return []RangeCoverageIssue{{Kind: "range_coverage_gap", Detail: "backup has zero shard groups"}}
	}
	var issues []RangeCoverageIssue
	fullCount := 0
	partials := make([]distribution.KeyRange, 0, len(groups))
	all := make([]distribution.KeyRange, 0, len(groups))

	for i, cut := range groups {
		r := cut.OwnedRange
		if !r.Valid() {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_invalid",
				Detail: fmt.Sprintf("group %d has invalid owned range %s", i, formatKeyRange(r)),
			})
			continue
		}
		all = append(all, r)
		if r.Start == (distribution.KeyspacePoint{}) && r.End.Max {
			fullCount++
		} else {
			partials = append(partials, r)
		}
	}
	if len(issues) > 0 {
		return issues
	}

	sortRanges := func(rs []distribution.KeyRange) {
		slices.SortFunc(rs, func(a, b distribution.KeyRange) int {
			if cmp := distribution.ComparePoints(a.Start, b.Start); cmp != 0 {
				return cmp
			}
			if a.End.Max != b.End.Max {
				if a.End.Max {
					return 1
				}
				return -1
			}
			return distribution.ComparePoints(a.End.Point, b.End.Point)
		})
	}

	if strictSingleKeyspace {
		sortRanges(all)
		var zero distribution.KeyspacePoint
		if all[0].Start != zero {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: fmt.Sprintf("missing leading keyspace [%x, %x)", zero[:], all[0].Start[:]),
			})
		}
		prev := all[0]
		for i := 1; i < len(all); i++ {
			cur := all[i]
			if prev.End.Max {
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_overlap",
					Detail: fmt.Sprintf("shard range %s overlaps prior full-tail range %s", formatKeyRange(cur), formatKeyRange(prev)),
				})
				continue
			}
			cmp := distribution.ComparePoints(cur.Start, prev.End.Point)
			if cmp < 0 {
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_overlap",
					Detail: fmt.Sprintf("overlapping shard ranges %s and %s", formatKeyRange(prev), formatKeyRange(cur)),
				})
				if cur.End.Max || (!prev.End.Max && distribution.ComparePoints(cur.End.Point, prev.End.Point) > 0) {
					prev = cur
				}
				continue
			}
			if cmp > 0 {
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_gap",
					Detail: fmt.Sprintf("keyspace coverage hole [%x, %x) between %s and %s", prev.End.Point[:], cur.Start[:], formatKeyRange(prev), formatKeyRange(cur)),
				})
			}
			prev = cur
		}
		if !prev.End.Max {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: fmt.Sprintf("missing trailing keyspace [%x, max)", prev.End.Point[:]),
			})
		}
		return issues
	}

	// Multi-distribution mode: each [0, Max) range is a complete 1-shard layer,
	// and any partial ranges must partition cleanly into complete contiguous
	// [0, Max) layers with zero holes and zero partial overlaps.
	if len(partials) == 0 {
		return nil
	}
	sortRanges(partials)
	var zero distribution.KeyspacePoint
	type openLayer struct {
		frontier distribution.KeyspacePoint
	}
	var open []openLayer
	for _, r := range partials {
		matched := -1
		for i, l := range open {
			if l.frontier == r.Start {
				matched = i
				break
			}
		}
		if matched >= 0 {
			if r.End.Max {
				open = slices.Delete(open, matched, matched+1)
			} else {
				open[matched].frontier = r.End.Point
			}
			continue
		}
		if r.Start == zero {
			if !r.End.Max {
				open = append(open, openLayer{frontier: r.End.Point})
			}
			continue
		}
		// Could not attach cleanly and does not start at 0: diagnose exact overlap or gap.
		overlapIdx := -1
		gapIdx := -1
		for i, l := range open {
			cmp := distribution.ComparePoints(r.Start, l.frontier)
			if cmp < 0 {
				overlapIdx = i
				break
			}
			if cmp > 0 && gapIdx < 0 {
				gapIdx = i
			}
		}
		if overlapIdx >= 0 {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_overlap",
				Detail: fmt.Sprintf("shard range %s overlaps existing frontier %x", formatKeyRange(r), open[overlapIdx].frontier[:]),
			})
			if r.End.Max {
				open = slices.Delete(open, overlapIdx, overlapIdx+1)
			} else if distribution.ComparePoints(r.End.Point, open[overlapIdx].frontier) > 0 {
				open[overlapIdx].frontier = r.End.Point
			}
		} else if gapIdx >= 0 {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: fmt.Sprintf("keyspace coverage hole [%x, %x) before shard range %s", open[gapIdx].frontier[:], r.Start[:], formatKeyRange(r)),
			})
			if r.End.Max {
				open = slices.Delete(open, gapIdx, gapIdx+1)
			} else {
				open[gapIdx].frontier = r.End.Point
			}
		} else {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: fmt.Sprintf("missing leading keyspace [%x, %x) before shard range %s", zero[:], r.Start[:], formatKeyRange(r)),
			})
			if !r.End.Max {
				open = append(open, openLayer{frontier: r.End.Point})
			}
		}
	}
	for _, l := range open {
		issues = append(issues, RangeCoverageIssue{
			Kind:   "range_coverage_gap",
			Detail: fmt.Sprintf("missing trailing keyspace [%x, max)", l.frontier[:]),
		})
	}
	return issues
}

func formatKeyRange(r distribution.KeyRange) string {
	if r.End.Max {
		return fmt.Sprintf("[%x, max)", r.Start[:])
	}
	return fmt.Sprintf("[%x, %x)", r.Start[:], r.End.Point[:])
}
