package storeio

import "testing"

// TestFreeLogResidencySkipsOptionalSegmentsPastTheLimit pins the replay-side
// bound: segments a record names are always read, and a segment read only for
// allocation quality is skipped when its published extents would not fit.
func TestFreeLogResidencySkipsOptionalSegmentsPastTheLimit(t *testing.T) {
	segments := []FreeSegment{
		{FirstOffset: 0, LargestFree: 4096, Count: 100},
		{FirstOffset: 1 << 20, LargestFree: 1 << 16, Count: 100},
		{FirstOffset: 2 << 20, LargestFree: 1 << 18, Count: 100},
		{FirstOffset: 3 << 20, LargestFree: 1 << 17, Count: 40},
	}
	records := []freeLogRecord{{delta: FreeDelta{Extent: FreeExtent{Offset: 16}}}}

	// Mandatory segment 0 (100) plus one record leaves room for exactly one
	// 40-extent segment: the two larger candidates are skipped although they
	// hold the larger free extents and the budget would admit them.
	resident := chooseFreeLogResidency(segments, records, 4, 150)
	if want := []bool{true, false, false, true}; !equalBools(resident, want) {
		t.Fatalf("resident = %v, want %v", resident, want)
	}
	// With room for everything the budget alone decides, largest first.
	resident = chooseFreeLogResidency(segments, records, 3, 1000)
	if want := []bool{true, false, true, true}; !equalBools(resident, want) {
		t.Fatalf("resident = %v, want %v", resident, want)
	}
	// A mandatory segment is read even when it alone exceeds the limit; the
	// replay then fails closed instead of merging records into nothing.
	resident = chooseFreeLogResidency(segments, records, 1, 10)
	if want := []bool{true, false, false, false}; !equalBools(resident, want) {
		t.Fatalf("resident = %v, want %v", resident, want)
	}
	if got := FreeLogReplayDemand(100, 1); got != 101 {
		t.Fatalf("demand = %d, want 101", got)
	}
}

func equalBools(a, b []bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
