package storeio

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"testing"
)

// Fits may only accept a tablet that the exact planner accepts too, both after
// Plan and after fences are added to it one by one.
func TestTabletFencePagesNeverOverpromise(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	accepted, refused := 0, 0
	for round := range 400 {
		count := 1 + rng.IntN(TabletLocalIdentityLocalCount)
		longest, shared := 2+rng.IntN(40), rng.IntN(12)
		if rng.IntN(4) == 0 {
			longest = 100 + rng.IntN(150-shared)
		}
		fences := make([][]byte, count)
		for i := range fences {
			fences[i] = make([]byte, shared+2+rng.IntN(longest))
			for b := range fences[i][shared:] {
				fences[i][shared+b] = byte(rng.Uint32())
			}
			if round%2 == 0 && rng.IntN(count) < 3 {
				fences[i][rng.IntN(shared+1)]++
			}
		}
		slices.SortFunc(fences, bytes.Compare)
		fences = slices.CompactFunc(fences, bytes.Equal)
		fences[0] = nil
		leaves := make([]SegmentedTabletRouterLeaf, len(fences))
		for i := range leaves {
			leaves[i] = SegmentedTabletRouterLeaf{LocalID: uint16(i), Fence: fences[i]}
		}
		var start []SegmentedTabletRouterLeaf
		var added [][]byte
		for i := range leaves {
			if i == 0 || rng.IntN(3) != 0 {
				start = append(start, leaves[i])
			} else {
				added = append(added, leaves[i].Fence)
			}
		}
		rng.Shuffle(len(added), func(i, j int) { added[i], added[j] = added[j], added[i] })
		var pages TabletFencePages
		pages.Plan(start)
		for _, fence := range added {
			pages.Add(fence)
		}
		_, _, err := PlanSegmentedTabletRouterAnchors(leaves)
		if pages.Fits() {
			accepted++
			if err != nil {
				t.Fatalf("pages accepted %d leaves with fences up to %d bytes: %v", len(leaves), longest, err)
			}
		} else if err != nil {
			refused++
		}
	}
	if accepted < 20 || refused < 20 {
		t.Fatalf("accepted %d, refused %d: the sample misses one side", accepted, refused)
	}
	// An integer key: planning again must stay rare while a tablet that is
	// filled to half takes many more leaves.
	leaves := make([]SegmentedTabletRouterLeaf, TabletLocalIdentityLocalCount/2)
	key := func(i int) []byte { return binary.BigEndian.AppendUint64([]byte{1}, uint64(i)*200009*256) }
	for i := 1; i < len(leaves); i++ {
		leaves[i] = SegmentedTabletRouterLeaf{LocalID: uint16(i), Fence: key(2 * i)}
	}
	var pages TabletFencePages
	pages.Plan(leaves)
	replans := 0
	for i, at := range rng.Perm(len(leaves))[:1400] {
		fence := key(2*at + 1)
		n, _ := slices.BinarySearchFunc(leaves, fence, func(l SegmentedTabletRouterLeaf, f []byte) int {
			return bytes.Compare(l.Fence, f)
		})
		leaves = slices.Insert(leaves, n, SegmentedTabletRouterLeaf{Fence: fence})
		if pages.Add(fence); pages.Fits() {
			continue
		}
		replans++
		if pages.Plan(leaves); !pages.Fits() {
			t.Fatalf("no room left after %d leaves", i)
		}
	}
	if replans > 40 {
		t.Fatalf("planned again %d times", replans)
	}
}

// A tablet that TabletFitsCuts accepts must take any fences between the cut
// leaves, and it must accept the tablets of an integer key that are far from full.
func TestTabletFitsCutsNeverOverpromises(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 5))
	accepted, refused := 0, 0
	for round := range 600 {
		count := 1 + rng.IntN(TabletLocalIdentityLocalCount)
		width, alphabet := 4+rng.IntN(8), 2+rng.IntN(255)
		if round%3 == 0 {
			width = 10 + rng.IntN(40)
		}
		key := func() []byte {
			k := make([]byte, width)
			for b := range k {
				k[b] = byte(rng.IntN(alphabet))
			}
			return k
		}
		fences := make([][]byte, count)
		for i := range fences {
			fences[i] = key()[:1+rng.IntN(width)]
		}
		slices.SortFunc(fences, bytes.Compare)
		fences = slices.CompactFunc(fences, bytes.Equal)
		fences[0] = nil
		leaves := make([]SegmentedTabletRouterLeaf, len(fences))
		for i := range leaves {
			leaves[i].Fence = fences[i]
		}
		cuts, longest := make(map[int]int), width+rng.IntN(3)
		for range rng.IntN(40) {
			cuts[rng.IntN(len(leaves))] = 2 + rng.IntN(31)
		}
		fits := TabletFitsCuts(leaves, func(rank int) (int, int) { return cuts[rank], longest })
		var after []SegmentedTabletRouterLeaf
		for rank := range leaves {
			after = append(after, leaves[rank])
			var between [][]byte
			for range cuts[rank] - 1 {
				// Any key of the leaf, some right after its fence.
				k := key()
				if n := min(len(leaves[rank].Fence), rng.IntN(width+1)); n > 0 {
					copy(k, leaves[rank].Fence[:n])
				}
				if bytes.Compare(k, leaves[rank].Fence) > 0 &&
					(rank+1 == len(leaves) || bytes.Compare(k, leaves[rank+1].Fence) < 0) {
					between = append(between, k)
				}
			}
			slices.SortFunc(between, bytes.Compare)
			for _, k := range slices.CompactFunc(between, bytes.Equal) {
				after = append(after, SegmentedTabletRouterLeaf{Fence: k})
			}
		}
		if !fits {
			refused++
			continue
		}
		accepted++
		for i := range after {
			after[i].LocalID = uint16(i)
		}
		if _, _, err := PlanSegmentedTabletRouterAnchors(after); err != nil {
			t.Fatalf("round %d: accepted %d leaves that become %d: %v", round, len(leaves), len(after), err)
		}
	}
	if accepted < 50 || refused < 50 {
		t.Fatalf("accepted %d, refused %d: the sample misses one side", accepted, refused)
	}
	leaves := make([]SegmentedTabletRouterLeaf, 3700)
	for i := 1; i < len(leaves); i++ {
		leaves[i].Fence = binary.BigEndian.AppendUint64([]byte{1}, uint64(i)*400009*256)
	}
	if !TabletFitsCuts(leaves, func(rank int) (int, int) {
		if rank%100 == 99 {
			return 6, 9
		}
		return 0, 0
	}) {
		t.Fatal("a tablet with room for 300 more leaves takes no cuts")
	}
}
