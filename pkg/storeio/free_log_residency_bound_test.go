package storeio

import (
	"errors"
	"testing"
)

// TestFreeLogResidencySkipsOptionalSegmentsPastTheLimit pins the replay-side
// bound: segments a record names are always read, and a segment read only for
// allocation quality is skipped when its published extents would not fit.
func TestFreeLogResidencySkipsOptionalSegmentsPastTheLimit(t *testing.T) {
	w := newFreeLogTestWriter(t)
	layout, err := MutableStoreLayout(testSuperblockPageSize)
	if err != nil {
		t.Fatal(err)
	}
	makeSeg := func(startPage, count, lengthPages int) FreeSegment {
		extents := make([]FreeExtent, count)
		stride := lengthPages + 1
		for i := range extents {
			extents[i] = FreeExtent{
				Offset:            layout.DataStart + uint64(startPage+i*stride)*uint64(testSuperblockPageSize),
				Length:            uint64(lengthPages) * uint64(testSuperblockPageSize),
				RetiredGeneration: 1,
			}
		}
		ref := w.image(extents)
		return segmentOf(ref, extents)
	}
	seg0 := makeSeg(200, 10, 1) // mandatory (targeted by delta), 10 extents
	seg1 := makeSeg(400, 10, 2) // optional, too large if limit only fits 15
	seg2 := makeSeg(600, 10, 4) // optional, largest free
	seg3 := makeSeg(800, 4, 3)  // optional, fits remaining 5 slots
	index := w.index([]FreeSegment{seg0, seg1, seg2, seg3}, PageRef{})
	delta := w.delta([]FreeDelta{{Op: FreeOpDelete, Extent: FreeExtent{Offset: seg0.FirstOffset}}}, PageRef{}, index)

	_, pages, err := w.cache.replayExternalFreeLog(delta, w.bounds(), nil, 15, 4)
	if err != nil {
		t.Fatalf("replayExternalFreeLog: %v", err)
	}
	if want := []bool{true, false, false, true}; !equalBools(pages.Resident, want) {
		t.Fatalf("resident = %v, want %v", pages.Resident, want)
	}
	// With room for everything, budget=3 picks mandatory seg0 + largest seg2, seg3.
	_, pages, err = w.cache.replayExternalFreeLog(delta, w.bounds(), nil, 1000, 3)
	if err != nil {
		t.Fatalf("replayExternalFreeLog budget=3: %v", err)
	}
	if want := []bool{true, false, true, true}; !equalBools(pages.Resident, want) {
		t.Fatalf("resident (budget=3) = %v, want %v", pages.Resident, want)
	}
	// A mandatory segment that exceeds the limit fails closed.
	if _, _, err := w.cache.replayExternalFreeLog(delta, w.bounds(), nil, 5, 1); !errors.Is(err, ErrRetiredExtentCapacity) {
		t.Fatalf("over-limit mandatory replay err = %v, want %v", err, ErrRetiredExtentCapacity)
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
