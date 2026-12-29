package query

import (
	"math/bits"

	"github.com/thesyncim/vibedb-ext/asofwindow"
)

func nextPow2Deque(need int) int {
	if need < 64 {
		return 64
	}
	return 1 << bits.Len(uint(need-1))
}

// ASOFDirection selects candidate matching direction for ASOFJoinInto.
type ASOFDirection = asofwindow.ASOFDirection

const (
	ASOFBackward = asofwindow.ASOFBackward
	ASOFForward  = asofwindow.ASOFForward
	ASOFNearest  = asofwindow.ASOFNearest
)

// RangeWindowAggRow holds exact RANGE BETWEEN aggregates for one row.
type RangeWindowAggRow = asofwindow.RangeWindowAggRow

// ASOFWindowScratch holds reusable monotonic-deque ring buffers.
type ASOFWindowScratch = asofwindow.ASOFWindowScratch

// ASOFJoinInto executes an O(N + M) two-pointer ASOF LEFT JOIN.
func ASOFJoinInto(
	leftPart []uint64, leftTS []int64,
	rightPart []uint64, rightTS []int64,
	dir ASOFDirection, tolerance int64, dst []int32,
) []int32 {
	return asofwindow.ASOFJoinInto(leftPart, leftTS, rightPart, rightTS, dir, tolerance, dst)
}

// SlidingMinMaxInto computes exact trailing sliding-window MIN and MAX.
func SlidingMinMaxInto(vals []int64, width int, minDst, maxDst []int64, sc *ASOFWindowScratch) ([]int64, []int64) {
	return asofwindow.SlidingMinMaxInto(vals, width, minDst, maxDst, sc)
}

// RangeWindowAggInto computes exact RANGE BETWEEN aggregates.
func RangeWindowAggInto(
	parts []uint64, ts, vals []int64,
	preceding, following int64,
	dst []RangeWindowAggRow, sc *ASOFWindowScratch,
) []RangeWindowAggRow {
	return asofwindow.RangeWindowAggInto(parts, ts, vals, preceding, following, dst, sc)
}
