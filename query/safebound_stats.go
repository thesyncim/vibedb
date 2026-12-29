package query

import "github.com/thesyncim/vibedb-ext/planner"

const (
	SafeBoundMagic         = planner.SafeBoundMagic
	SafeBoundMaxTopK       = planner.SafeBoundMaxTopK
	SafeBoundMaxBuckets    = planner.SafeBoundMaxBuckets
	SafeBoundMaxRels       = planner.SafeBoundMaxRels
	SafeBoundMaxColsPerRel = planner.SafeBoundMaxColsPerRel
	SafeBoundMaxAttrs      = planner.SafeBoundMaxAttrs
)

var ErrSafeBoundCorrupt = planner.ErrSafeBoundCorrupt

type (
	SafeBoundBucket   = planner.SafeBoundBucket
	SafeBoundColStats = planner.SafeBoundColStats
	SafeBoundRelation = planner.SafeBoundRelation
	SafeBoundEdge     = planner.SafeBoundEdge
	SafeBoundQuery    = planner.SafeBoundQuery
)

func BuildSafeBoundFromDegrees(degrees []uint64) SafeBoundColStats {
	return planner.BuildSafeBoundFromDegrees(degrees)
}

func BuildSafeBoundFromSortedDesc(sorted []uint64) SafeBoundColStats {
	return planner.BuildSafeBoundFromSortedDesc(sorted)
}

func BuildSafeBoundFromInt64Keys(keys []int64) SafeBoundColStats {
	return planner.BuildSafeBoundFromInt64Keys(keys)
}

func UnmarshalSafeBoundColStats(src []byte) (SafeBoundColStats, error) {
	return planner.UnmarshalSafeBoundColStats(src)
}

func EstimateStarJoinBound(cols []SafeBoundColStats) uint64 {
	return planner.EstimateStarJoinBound(cols)
}

func EstimateBinaryJoinBound(a, b SafeBoundColStats) uint64 {
	return planner.EstimateBinaryJoinBound(a, b)
}

func EstimateNaiveIndependence(a, b SafeBoundColStats) uint64 {
	return planner.EstimateNaiveIndependence(a, b)
}
