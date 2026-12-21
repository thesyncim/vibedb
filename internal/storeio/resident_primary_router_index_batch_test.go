package storeio

import (
	"math/rand/v2"
	"testing"
)

// TestResidentBucketReplaceManyMatchesRebuild checks batched edits against a
// fresh build of the same entry set, and that earlier versions stay intact.
func TestResidentBucketReplaceManyMatchesRebuild(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	live := map[BucketID]residentRouteEntry{}
	entry := func(tablet, local uint32) residentRouteEntry {
		bucket, ok := MakeTabletLocalIdentityBucket(tablet, local)
		if !ok {
			t.Fatalf("bucket %d/%d", tablet, local)
		}
		return newResidentRouteEntry([]byte("f"), PageRef{Offset: 4096, Length: 4096}, BucketID(bucket))
	}
	var index *residentBucketIndex
	type version struct {
		index *residentBucketIndex
		want  map[BucketID]residentRouteEntry
	}
	var versions []version
	for round := 0; round < 200; round++ {
		var old, repl []residentRouteEntry
		for b, e := range live {
			if rng.IntN(3) == 0 {
				old = append(old, e)
				delete(live, b)
			}
		}
		for range rng.IntN(64) {
			e := entry(uint32(rng.IntN(5)), uint32(rng.IntN(300)))
			b := mustResidentCellBucket(e.cell)
			if _, dup := live[b]; dup {
				continue
			}
			live[b] = e
			repl = append(repl, e)
		}
		index = index.replaceMany(old, repl)
		want := make(map[BucketID]residentRouteEntry, len(live))
		entries := make([]residentRouteEntry, 0, len(live))
		for b, e := range live {
			want[b] = e
			entries = append(entries, e)
		}
		versions = append(versions, version{index, want})
		built, err := residentBucketBuild(entries)
		if err != nil {
			t.Fatal(err)
		}
		if index.count != built.count || index.hasMax != built.hasMax || index.maximum != built.maximum ||
			index.retainedBytes() != built.retainedBytes() {
			t.Fatalf("round %d: batched %+v, rebuilt %+v", round, *index, *built)
		}
	}
	for i, v := range versions {
		if v.index.count != len(v.want) {
			t.Fatalf("version %d count %d, want %d", i, v.index.count, len(v.want))
		}
		for b, e := range v.want {
			got, ok := v.index.lookup(b)
			if !ok || got.cell != e.cell {
				t.Fatalf("version %d lost bucket %d", i, b)
			}
			tablet, local, _ := SplitTabletLocalIdentityBucket(uint32(b))
			if set, ok := v.index.tabletLocals(tablet); !ok || !set.contains(uint32(local)) {
				t.Fatalf("version %d locals miss %d", i, b)
			}
		}
	}
}
