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
			var b [128]byte
			out := append(b[:0], "group "...)
			out = strconv.AppendInt(out, int64(i), 10)
			out = append(out, " has invalid owned range "...)
			out = appendKeyRange(out, r)
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_invalid",
				Detail: string(out),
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
			var b [160]byte
			out := append(b[:0], "missing leading keyspace ["...)
			out = appendHexSlice(out, zero[:])
			out = append(out, ',', ' ')
			out = appendHexSlice(out, all[0].Start[:])
			out = append(out, ')')
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: string(out),
			})
		}
		prev := all[0]
		for i := 1; i < len(all); i++ {
			cur := all[i]
			if prev.End.Max {
				var b [192]byte
				out := append(b[:0], "shard range "...)
				out = appendKeyRange(out, cur)
				out = append(out, " overlaps prior full-tail range "...)
				out = appendKeyRange(out, prev)
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_overlap",
					Detail: string(out),
				})
				continue
			}
			cmp := distribution.ComparePoints(cur.Start, prev.End.Point)
			if cmp < 0 {
				var b [192]byte
				out := append(b[:0], "overlapping shard ranges "...)
				out = appendKeyRange(out, prev)
				out = append(out, " and "...)
				out = appendKeyRange(out, cur)
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_overlap",
					Detail: string(out),
				})
				if cur.End.Max || (!prev.End.Max && distribution.ComparePoints(cur.End.Point, prev.End.Point) > 0) {
					prev = cur
				}
				continue
			}
			if cmp > 0 {
				var b [256]byte
				out := append(b[:0], "keyspace coverage hole ["...)
				out = appendHexSlice(out, prev.End.Point[:])
				out = append(out, ',', ' ')
				out = appendHexSlice(out, cur.Start[:])
				out = append(out, ") between "...)
				out = appendKeyRange(out, prev)
				out = append(out, " and "...)
				out = appendKeyRange(out, cur)
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_gap",
					Detail: string(out),
				})
			}
			prev = cur
		}
		if !prev.End.Max {
			var b [128]byte
			out := append(b[:0], "missing trailing keyspace ["...)
			out = appendHexSlice(out, prev.End.Point[:])
			out = append(out, ", max)"...)
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: string(out),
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
			var b [192]byte
			out := append(b[:0], "shard range "...)
			out = appendKeyRange(out, r)
			out = append(out, " overlaps existing frontier "...)
			out = appendHexSlice(out, open[overlapIdx].frontier[:])
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_overlap",
				Detail: string(out),
			})
			if r.End.Max {
				open = slices.Delete(open, overlapIdx, overlapIdx+1)
			} else if distribution.ComparePoints(r.End.Point, open[overlapIdx].frontier) > 0 {
				open[overlapIdx].frontier = r.End.Point
			}
		} else if gapIdx >= 0 {
			var b [256]byte
			out := append(b[:0], "keyspace coverage hole ["...)
			out = appendHexSlice(out, open[gapIdx].frontier[:])
			out = append(out, ',', ' ')
			out = appendHexSlice(out, r.Start[:])
			out = append(out, ") before shard range "...)
			out = appendKeyRange(out, r)
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: string(out),
			})
			if r.End.Max {
				open = slices.Delete(open, gapIdx, gapIdx+1)
			} else {
				open[gapIdx].frontier = r.End.Point
			}
		} else {
			var b [256]byte
			out := append(b[:0], "missing leading keyspace ["...)
			out = appendHexSlice(out, zero[:])
			out = append(out, ',', ' ')
			out = appendHexSlice(out, r.Start[:])
			out = append(out, ") before shard range "...)
			out = appendKeyRange(out, r)
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: string(out),
			})
			if !r.End.Max {
				open = append(open, openLayer{frontier: r.End.Point})
			}
		}
	}
	for _, l := range open {
		var b [128]byte
		out := append(b[:0], "missing trailing keyspace ["...)
		out = appendHexSlice(out, l.frontier[:])
		out = append(out, ", max)"...)
		issues = append(issues, RangeCoverageIssue{
			Kind:   "range_coverage_gap",
			Detail: string(out),
		})
	}
	return issues
}

func formatKeyRange(r distribution.KeyRange) string {
	var b [128]byte
	return string(appendKeyRange(b[:0], r))
}
