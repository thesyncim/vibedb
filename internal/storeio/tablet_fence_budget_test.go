package storeio

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"
)

// Fits may only accept a tablet that the exact planner accepts too.
func TestTabletFenceBudgetNeverOverpromises(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	accepted, refused := 0, 0
	for range 400 {
		count := 1 + rng.IntN(TabletLocalIdentityLocalCount)
		longest := 2 + rng.IntN(40)
		if rng.IntN(4) == 0 {
			longest = 100 + rng.IntN(150)
		}
		fences := make([][]byte, count)
		for i := range fences {
			fences[i] = make([]byte, 2+rng.IntN(longest))
			for b := range fences[i] {
				fences[i][b] = byte(rng.Uint32())
			}
		}
		slices.SortFunc(fences, bytes.Compare)
		fences = slices.CompactFunc(fences, bytes.Equal)
		fences[0] = nil
		var budget TabletFenceBudget
		leaves := make([]SegmentedTabletRouterLeaf, len(fences))
		for i := range leaves {
			leaves[i] = SegmentedTabletRouterLeaf{LocalID: uint16(i), Fence: fences[i]}
			budget.Add(fences[i])
		}
		_, _, err := PlanSegmentedTabletRouterAnchors(leaves)
		if budget.Fits() {
			accepted++
			if err != nil {
				t.Fatalf("budget accepted %d leaves with fences up to %d bytes: %v", len(leaves), longest, err)
			}
		} else if err != nil {
			refused++
		}
	}
	if accepted == 0 || refused == 0 {
		t.Fatalf("accepted %d, refused %d: the sample misses one side", accepted, refused)
	}
}
