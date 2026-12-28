package query

import (
	"math"

	"github.com/thesyncim/vibedb/internal/filterterm"
)

func checkedAddInt64(a, b int64) (int64, bool) { return filterterm.AddInt64(a, b) }

func absInt64(v int64) uint64 { return filterterm.AbsInt64(v) }

func uintDigits(v uint64) int { return filterterm.UintDigits(v) }

func equalBytes(a, b []byte) bool { return string(a) == string(b) }

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func checkedSizeAdd(left, right int) (int, bool) {
	if left < 0 || right < 0 || left > math.MaxInt-right {
		return 0, false
	}
	return left + right, true
}

func saturatedIntAdd(left, right int) int {
	if right > 0 && left > math.MaxInt-right {
		return math.MaxInt
	}
	if right < 0 && left < math.MinInt-right {
		return math.MinInt
	}
	return left + right
}
