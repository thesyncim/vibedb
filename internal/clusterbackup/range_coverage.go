package clusterbackup

import (
	"encoding/hex"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
)

func appendHexSlice(dst, b []byte) []byte {
	start := len(dst)
	dst = slices.Grow(dst, len(b)*2)
	dst = dst[:start+len(b)*2]
	hex.Encode(dst[start:], b)
	return dst
}

func appendKeyRange(dst []byte, r distribution.KeyRange) []byte {
	dst = append(dst, '[')
	dst = appendHexSlice(dst, r.Start[:])
	dst = append(dst, ',', ' ')
	if r.End.Max {
		return append(dst, "max)"...)
	}
	dst = appendHexSlice(dst, r.End.Point[:])
	return append(dst, ')')
}

func rangeHoleIssue(prefix string, from, to distribution.KeyspacePoint, toMax bool, mid string, r1, r2 *distribution.KeyRange) RangeCoverageIssue {
	var b [256]byte
	out := append(b[:0], prefix...)
	out = append(out, '[')
	out = appendHexSlice(out, from[:])
	out = append(out, ',', ' ')
	if toMax {
		out = append(out, "max)"...)
	} else {
		out = appendHexSlice(out, to[:])
		out = append(out, ')')
	}
	if mid != "" {
		out = append(out, mid...)
	}
	if r1 != nil {
		out = appendKeyRange(out, *r1)
	}
	if r2 != nil {
		out = append(out, " and "...)
		out = appendKeyRange(out, *r2)
	}
	return RangeCoverageIssue{Kind: "range_coverage_gap", Detail: string(out)}
}

func rangeOverlapIssue(prefix string, r1 distribution.KeyRange, mid string, r2 *distribution.KeyRange, frontier *distribution.KeyspacePoint) RangeCoverageIssue {
	var b [256]byte
	out := append(b[:0], prefix...)
	out = appendKeyRange(out, r1)
	out = append(out, mid...)
	if r2 != nil {
		out = appendKeyRange(out, *r2)
	} else if frontier != nil {
		out = appendHexSlice(out, frontier[:])
	}
	return RangeCoverageIssue{Kind: "range_coverage_overlap", Detail: string(out)}
}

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
	partials := make([]distribution.KeyRange, 0, len(groups))
	all := make([]distribution.KeyRange, 0, len(groups))

	for i, cut := range groups {
		r := cut.OwnedRange
		if !r.Valid() {
			var b [128]byte
			out := append(b[:0], "group "...)
			out = strconv.AppendInt(out, int64(i), 10)
			out = append(out, " has invalid owned range "...)
			out = appendKeyRange(out, r)
			issues = append(issues, RangeCoverageIssue{Kind: "range_invalid", Detail: string(out)})
			continue
		}
		all = append(all, r)
		if r.Start != (distribution.KeyspacePoint{}) || !r.End.Max {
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

	var zero distribution.KeyspacePoint
	if strictSingleKeyspace {
		sortRanges(all)
		if all[0].Start != zero {
			issues = append(issues, rangeHoleIssue("missing leading keyspace ", zero, all[0].Start, false, "", nil, nil))
		}
		prev := all[0]
		for i := 1; i < len(all); i++ {
			cur := all[i]
			if prev.End.Max {
				issues = append(issues, rangeOverlapIssue("shard range ", cur, " overlaps prior full-tail range ", &prev, nil))
				continue
			}
			cmp := distribution.ComparePoints(cur.Start, prev.End.Point)
			if cmp < 0 {
				issues = append(issues, rangeOverlapIssue("overlapping shard ranges ", prev, " and ", &cur, nil))
				if cur.End.Max || (!prev.End.Max && distribution.ComparePoints(cur.End.Point, prev.End.Point) > 0) {
					prev = cur
				}
				continue
			}
			if cmp > 0 {
				issues = append(issues, rangeHoleIssue("keyspace coverage hole ", prev.End.Point, cur.Start, false, " between ", &prev, &cur))
			}
			prev = cur
		}
		if !prev.End.Max {
			issues = append(issues, rangeHoleIssue("missing trailing keyspace ", prev.End.Point, zero, true, "", nil, nil))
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
	var open []distribution.KeyspacePoint
	advance := func(idx int, r distribution.KeyRange) {
		if r.End.Max {
			open = slices.Delete(open, idx, idx+1)
		} else {
			open[idx] = r.End.Point
		}
	}
	for _, r := range partials {
		matched := slices.Index(open, r.Start)
		if matched >= 0 {
			advance(matched, r)
			continue
		}
		if r.Start == zero {
			if !r.End.Max {
				open = append(open, r.End.Point)
			}
			continue
		}
		// Could not attach cleanly and does not start at 0: diagnose exact overlap or gap.
		overlapIdx, gapIdx := -1, -1
		for i, frontier := range open {
			cmp := distribution.ComparePoints(r.Start, frontier)
			if cmp < 0 {
				overlapIdx = i
				break
			}
			if cmp > 0 && gapIdx < 0 {
				gapIdx = i
			}
		}
		if overlapIdx >= 0 {
			issues = append(issues, rangeOverlapIssue("shard range ", r, " overlaps existing frontier ", nil, &open[overlapIdx]))
			if r.End.Max || distribution.ComparePoints(r.End.Point, open[overlapIdx]) > 0 {
				advance(overlapIdx, r)
			}
		} else if gapIdx >= 0 {
			issues = append(issues, rangeHoleIssue("keyspace coverage hole ", open[gapIdx], r.Start, false, " before shard range ", &r, nil))
			advance(gapIdx, r)
		} else {
			issues = append(issues, rangeHoleIssue("missing leading keyspace ", zero, r.Start, false, " before shard range ", &r, nil))
			if !r.End.Max {
				open = append(open, r.End.Point)
			}
		}
	}
	for _, frontier := range open {
		issues = append(issues, rangeHoleIssue("missing trailing keyspace ", frontier, zero, true, "", nil, nil))
	}
	return issues
}
