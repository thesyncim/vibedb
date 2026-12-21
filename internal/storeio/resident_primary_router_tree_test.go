package storeio

import (
	"fmt"
	"testing"
)

func TestResidentPrimaryRouterTallTreeShrinksAndCollapsesRoot(t *testing.T) {
	const count = residentRouteBlockSize*residentRouteFanout + 1
	entries := make([]residentRouteEntry, count)
	for i := range entries {
		bucketU, ok := MakeTabletLocalIdentityBucket(uint32(i/TabletLocalIdentityLocalCount), uint32(i%TabletLocalIdentityLocalCount))
		if !ok {
			t.Fatal("bucket")
		}
		bucket := BucketID(bucketU)
		id, _ := CommonPrimaryLeafLogicalID(bucket)
		var fence []byte
		if i != 0 {
			fence = []byte(fmt.Sprintf("%08d", i))
		}
		entries[i] = newResidentRouteEntry(fence, PageRef{Offset: uint64(i+1) * 4096, LogicalID: id, Generation: 1, Length: 4096, Kind: PagePrimaryLeaf}, bucket)
	}
	index, err := residentBucketBuild(entries)
	if err != nil {
		t.Fatal(err)
	}
	router := &ResidentPrimaryRouter{tree: buildResidentRouteTree(entries), buckets: index}
	router.treeBytes = router.tree.bytes
	router.generation.Store(1)
	router.refreshTreeFloor()
	old := router
	if len(router.tree.children) == 0 || len(router.tree.children[0].children) == 0 {
		t.Fatal("fixture did not build tall tree")
	}
	for generation := uint64(2); generation <= 130; generation++ {
		route, ok := router.RouteAtRank(router.Len() - 1)
		if !ok {
			t.Fatal("tail route")
		}
		router, err = router.RemoveLeaf(route, generation)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(router.tree.children) == 0 || len(router.tree.children[0].children) != 0 {
		t.Fatal("one-child root did not collapse")
	}
	if old.Len() != count {
		t.Fatalf("old image length = %d", old.Len())
	}
	for _, rank := range []int{0, 127, 4096, router.Len() - 1} {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			t.Fatalf("rank %d", rank)
		}
		resolved, ok := router.ResolveBucketID(route.Bucket)
		if !ok || resolved.Ref != route.Ref {
			t.Fatalf("bucket %d", route.Bucket)
		}
	}
}

func TestResidentPrimaryRouterReplaceTabletsRejectsFloorMoveAndExistingTablet(t *testing.T) {
	router := residentPrimaryRouterGenerationTestFixture(t)
	old, _ := router.RouteAtRank(0)
	leaf := SegmentedTabletRouterLeaf{LocalID: uint16(old.Bucket), Ref: old.Ref}
	leaf.Ref.Generation = 101
	if _, err := router.ReplaceTablets(0, []ResidentPrimaryTabletReplacement{{TabletID: 0, Floor: []byte("moved"), Leaves: []SegmentedTabletRouterLeaf{leaf}}}, 101); err == nil {
		t.Fatal("accepted moved first floor")
	}
	for rank := 1; rank < 3; rank++ {
		other, _ := router.RouteAtRank(rank)
		existing, _ := MakeTabletLocalIdentityBucket(1, uint32(rank))
		other.cell.meta.Store(uint64(other.Ref.Length) | uint64(existing)<<32)
	}
	router.buckets, _ = residentBucketBuild(router.treeEntries())
	newBucket, _ := MakeTabletLocalIdentityBucket(1, 3)
	newID, _ := CommonPrimaryLeafLogicalID(BucketID(newBucket))
	foreign := SegmentedTabletRouterLeaf{LocalID: 3, Ref: PageRef{Offset: 8192, LogicalID: newID, Generation: 101, Length: 4096, Kind: PagePrimaryLeaf}}
	if _, err := router.ReplaceTablets(0, []ResidentPrimaryTabletReplacement{{TabletID: 1, Leaves: []SegmentedTabletRouterLeaf{foreign}}}, 101); err == nil {
		t.Fatal("accepted disconnected existing tablet")
	}
}

func TestResidentPrimaryRouterPrepareTabletUpdates(t *testing.T) {
	r := residentPrimaryRouterGenerationTestFixture(t)

	var leaves [3]SegmentedTabletRouterLeaf
	for i := range leaves {
		old, _ := r.RouteAtRank(i)
		leaves[i] = SegmentedTabletRouterLeaf{LocalID: uint16(old.Bucket), Fence: r.fence(i), Ref: old.Ref}
		leaves[i].Ref.Generation = 101
	}
	updates, ok := r.PrepareTabletUpdates(0, leaves[:], 101)
	if !ok {
		t.Fatal("unchanged boundaries rejected")
	}
	if _, ok := r.PrepareTabletUpdates(0, leaves[:2], 101); ok {
		t.Fatal("partial tablet accepted")
	}
	if _, ok := r.PrepareTabletUpdates(0, leaves[:], 100); ok {
		t.Fatal("stale update accepted")
	}
	for _, change := range []func(*[3]SegmentedTabletRouterLeaf){
		func(l *[3]SegmentedTabletRouterLeaf) { l[1].Fence = []byte("n") },
		func(l *[3]SegmentedTabletRouterLeaf) { l[2] = l[1] },
		func(l *[3]SegmentedTabletRouterLeaf) { l[2].Ref.Generation++ },
		func(l *[3]SegmentedTabletRouterLeaf) { l[2].Ref.LogicalID++ },
	} {
		bad := leaves
		change(&bad)
		if _, ok := r.PrepareTabletUpdates(0, bad[:], 101); ok {
			t.Fatal("invalid update accepted")
		}
	}
	if r.Generation() != 100 {
		t.Fatal("preflight changed visible generation")
	}
	updates.Publish()
	for i, l := range leaves {
		got, ok := r.RouteAtRank(i)
		if !ok || got.Ref != l.Ref || r.Generation() != 101 {
			t.Fatalf("bad publication at %d", i)
		}
	}
}

func wideTabletUpdates(t testing.TB, count int) (*ResidentPrimaryRouter, []SegmentedTabletRouterLeaf) {
	t.Helper()
	entries := make([]residentRouteEntry, count+2)
	leaves := make([]SegmentedTabletRouterLeaf, count)
	for i := range entries {
		tablet, local := uint32(1), uint32(i-1)
		if i == 0 {
			tablet, local = 0, 0
		} else if i > count {
			tablet, local = 2, 0
		}
		raw, ok := MakeTabletLocalIdentityBucket(tablet, local)
		if !ok {
			t.Fatal("bucket")
		}
		bucket := BucketID(raw)
		id, _ := CommonPrimaryLeafLogicalID(bucket)
		var fence []byte
		if i > 0 {
			fence = []byte(fmt.Sprintf("%08d", i))
		}
		ref := PageRef{Offset: uint64(i+1) * 4096, LogicalID: id, Generation: 1, Length: 4096, Kind: PagePrimaryLeaf}
		entries[i] = newResidentRouteEntry(fence, ref, bucket)
		if tablet == 1 {
			if i == 1 {
				fence = nil
			}
			leaves[i-1] = SegmentedTabletRouterLeaf{LocalID: uint16(local), Fence: fence, Ref: ref}
		}
	}
	index, err := residentBucketBuild(entries)
	if err != nil {
		t.Fatal(err)
	}
	r := &ResidentPrimaryRouter{tree: buildResidentRouteTree(entries), buckets: index}
	r.generation.Store(1)
	r.refreshTreeFloor()
	return r, leaves
}

func TestResidentPrimaryRouterWideTabletUpdates(t *testing.T) {
	r, leaves := wideTabletUpdates(t, TabletLocalIdentityLocalCount)
	for _, i := range []int{residentRouteBlockSize - 2, residentRouteBlockSize - 1, len(leaves) - 1} {
		leaves[i].Ref.Generation = 2
	}
	last := len(leaves) - 1
	leaves[last].LocalID = 0
	if _, ok := r.PrepareTabletUpdates(1, leaves, 2); ok {
		t.Fatal("accepted duplicate in final block")
	}
	leaves[last].LocalID = uint16(last)
	if n := testing.AllocsPerRun(10, func() {
		gen := r.Generation() + 1
		leaves[last].Ref.Generation = gen
		u, ok := r.PrepareTabletUpdates(1, leaves, gen)
		if !ok {
			t.Fatal("rejected full tablet")
		}
		u.Publish()
	}); n != 0 {
		t.Fatalf("allocations %v", n)
	}
	for i := range r.Len() {
		route, ok := r.RouteAtRank(i)
		if !ok {
			t.Fatal(i)
		}
		if i == 0 || i == r.Len()-1 {
			if route.Ref.Generation != 1 {
				t.Fatal("neighbor modified")
			}
		} else if route.Ref != leaves[i-1].Ref {
			t.Fatal(i)
		}
	}
}

func BenchmarkResidentTabletUpdates(b *testing.B) {
	for _, count := range []int{1, 8, 129, TabletLocalIdentityLocalCount} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			r, leaves := wideTabletUpdates(b, count)
			b.ReportAllocs()
			for b.Loop() {
				gen := r.Generation() + 1
				leaves[count/2].Ref.Generation = gen
				u, ok := r.PrepareTabletUpdates(1, leaves, gen)
				if !ok {
					b.Fatal("prepare")
				}
				u.Publish()
			}
		})
	}
}

func TestResidentPrimaryRouterSparseRange(t *testing.T) {
	r, leaves := wideTabletUpdates(t, TabletLocalIdentityLocalCount)
	for _, bounds := range [][2]int{{-1, 1}, {1, 1}, {2, 1}, {0, len(leaves) + 1}} {
		if _, ok := r.PrepareTabletRange(1, leaves, bounds[0], bounds[1], 2); ok {
			t.Fatalf("invalid range %v", bounds)
		}
	}
	for j, i := range []int{0, residentRouteBlockSize - 1, len(leaves) - 1} {
		gen := uint64(j + 2)
		leaves[i].Ref.Generation = gen
		floor := leaves[i].Fence
		leaves[i].Fence = []byte("wrong")
		if _, ok := r.PrepareTabletRange(1, leaves, i, i+1, gen); ok {
			t.Fatal("moved fence accepted")
		}
		leaves[i].Fence = floor
		u, ok := r.PrepareTabletRange(1, leaves, i, i+1, gen)
		if !ok || len(u.leaves) != 1 || u.start != i+1 {
			t.Fatalf("range at %d", i)
		}
		u.Publish()
	}
	for i, leaf := range leaves {
		route, ok := r.RouteAtRank(i + 1)
		if !ok || route.Ref != leaf.Ref {
			t.Fatalf("mismatch at %d", i)
		}
	}
}

func BenchmarkResidentTabletSparseRange(b *testing.B) {
	for _, count := range []int{1, 8, 129, TabletLocalIdentityLocalCount} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			r, leaves := wideTabletUpdates(b, count)
			i := count / 2
			b.ReportAllocs()
			for b.Loop() {
				gen := r.Generation() + 1
				leaves[i].Ref.Generation = gen
				u, ok := r.PrepareTabletRange(1, leaves, i, i+1, gen)
				if !ok {
					b.Fatal("prepare")
				}
				u.Publish()
			}
		})
	}
}

func TestResidentTabletSparseReplacement(t *testing.T) {
	r := residentPrimaryRouterScalingFixture(t, 1)
	old, _ := r.RouteAtRank(0)
	for i, local := range []uint16{4095, 64, 63, 0} {
		bucket, _ := MakeTabletLocalIdentityBucket(0, uint32(local))
		logical, _ := CommonPrimaryLeafLogicalID(BucketID(bucket))
		ref := old.Ref
		ref.Generation = uint64(101 + i)
		ref.LogicalID = logical
		ref.Offset += uint64(i+1) * 4096
		next, err := r.ReplaceTablets(0, []ResidentPrimaryTabletReplacement{{TabletID: 0, Leaves: []SegmentedTabletRouterLeaf{{LocalID: local, Ref: ref}}}}, ref.Generation)
		if err != nil {
			t.Fatal(err)
		}
		if got, ok := next.RouteAtRank(0); !ok || got.Ref != ref || got.Bucket != BucketID(bucket) {
			t.Fatalf("new route %+v", got)
		}
		if got, ok := r.RouteAtRank(0); !ok || got.Ref != old.Ref {
			t.Fatal("old route changed")
		}
		r = next
		old, _ = r.RouteAtRank(0)
	}
}

func BenchmarkResidentTabletDetach(b *testing.B) {
	r := residentPrimaryRouterScalingFixture(b, 1)
	old, _ := r.RouteAtRank(0)
	ref := old.Ref
	ref.Generation++
	tablets := []ResidentPrimaryTabletReplacement{{TabletID: 0, Leaves: []SegmentedTabletRouterLeaf{{Ref: ref}}}}
	b.ReportAllocs()
	for b.Loop() {
		next, err := r.ReplaceTablets(0, tablets, ref.Generation)
		if err != nil {
			b.Fatal(err)
		}
		residentPrimaryRouterScalingSink = next
	}
}

func TestResidentRouteSplitCopiesEditOnce(t *testing.T) {
	entries := make([]residentRouteEntry, residentRouteBlockSize)
	for i := range entries {
		entries[i] = residentRouteEntry{cell: new(residentRouteCell), fence: []byte{byte(i), 0}}
	}
	root := newResidentRouteLeaf(entries)
	for _, rank := range []int{0, 1, 63, 64, 65, 127} {
		for _, size := range []int{1, 2, 3, 129, 257} {
			repl := make([]residentRouteEntry, size)
			for i := range repl {
				repl[i] = residentRouteEntry{cell: new(residentRouteCell), fence: []byte{byte(rank), byte(i >> 8), byte(i)}}
			}
			want := append([]residentRouteEntry(nil), entries[:rank]...)
			want = append(want, repl...)
			want = append(want, entries[rank+1:]...)
			tree := replaceResidentTreeRange(root, rank, 1, repl)
			clear(repl)
			if tree.total != len(want) {
				t.Fatalf("rank %d size %d: total %d", rank, size, tree.total)
			}
			for i, entry := range want {
				got, ok := tree.at(i)
				found, pos, valid := tree.floor(entry.fence)
				if !ok || !valid || pos != i || found.cell != entry.cell || got.cell != entry.cell {
					t.Fatalf("rank %d size %d: mismatched entry %d", rank, size, i)
				}
			}
			for i, entry := range entries {
				if root.leaves[i].cell != entry.cell {
					t.Fatalf("source changed at %d", i)
				}
			}
		}
	}
}

func TestResidentRouteConsecutiveSplitsPreserveSnapshots(t *testing.T) {
	r := residentPrimaryRouterAllocationFixture(t, residentRouteBlockSize, 8)
	var held []*ResidentPrimaryRouter
	for n := r.Len(); n < 2*residentRouteBlockSize+2; n++ {
		held = append(held, r)
		last, ok := r.RouteAtRank(n - 1)
		if !ok {
			t.Fatal("missing last route")
		}
		left, right := last.Ref, last.Ref
		gen := r.Generation() + 1
		left.Generation, right.Generation = gen, gen
		left.Offset += 8192
		right.Offset = left.Offset + 4096
		right.LogicalID, _ = CommonPrimaryLeafLogicalID(BucketID(n))
		key := fmt.Appendf(nil, "%08d", n)
		next, err := r.SplitLeaf(last, left, BucketID(n), key, right, gen)
		if err != nil {
			t.Fatal(err)
		}
		clear(key)
		r = next
	}
	for i, old := range held {
		count := i + residentRouteBlockSize
		if old.Len() != count || old.Generation() != uint64(100+i) {
			t.Fatalf("snapshot %d changed", i)
		}
		if _, ok := old.ResolveBucketID(BucketID(count)); ok {
			t.Fatalf("snapshot %d gained a later entry", i)
		}
		for j := range count {
			route, ok := old.ResolveBucketID(BucketID(j))
			if !ok || route.Rank() != j || route.Ref.Generation > old.Generation() || string(old.fence(j)) != fmt.Sprintf("%08d", j) {
				t.Fatalf("snapshot %d lost route %d", i, j)
			}
		}
	}
}
