package durable

import (
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibejson"
)

func TestFoldCrewCacheReuseGrowAndBound(t *testing.T) {
	var cache primaryFoldCrewCache

	// Empty cache returns nil.
	if got := cache.get(2); got != nil {
		t.Fatalf("empty cache returned %p", got)
	}

	c2 := &primaryFoldCrew{
		lanes:  make([]primaryFoldLane, 2),
		leaves: make([]primaryFoldSlot, 2*primaryFoldLeavesPerWorker),
		work:   make(chan int, 2),
	}
	c4 := &primaryFoldCrew{
		lanes:  make([]primaryFoldLane, 4),
		leaves: make([]primaryFoldSlot, 4*primaryFoldLeavesPerWorker),
		work:   make(chan int, 4),
	}
	cache.put(c2)
	cache.put(c4)

	// Extra puts beyond maxCachedPrimaryFoldCrews are dropped.
	extra := &primaryFoldCrew{lanes: make([]primaryFoldLane, 8)}
	cache.put(extra)
	if len(cache.crews) != maxCachedPrimaryFoldCrews {
		t.Fatalf("cache len = %d, want %d", len(cache.crews), maxCachedPrimaryFoldCrews)
	}

	// Best fit for 2 workers picks c2, leaving c4 for larger requests.
	if got := cache.get(2); got != c2 {
		t.Fatalf("get(2) = %p, want c2 (%p)", got, c2)
	}
	if got := cache.get(3); got != c4 {
		t.Fatalf("get(3) = %p, want c4 (%p)", got, c4)
	}
	if got := cache.get(1); got != nil {
		t.Fatalf("drained cache returned %p", got)
	}

	// When no cached crew is large enough, get returns the largest available.
	cache.put(c2)
	cache.put(c4)
	if got := cache.get(6); got != c4 {
		t.Fatalf("get(6) = %p, want largest cached crew c4 (%p)", got, c4)
	}
}

func isolatePrimaryFoldCrews(t testing.TB) {
	t.Helper()
	primaryFoldCrews.mu.Lock()
	saved := primaryFoldCrews.crews
	primaryFoldCrews.crews = nil
	primaryFoldCrews.mu.Unlock()
	t.Cleanup(func() {
		primaryFoldCrews.mu.Lock()
		primaryFoldCrews.crews = saved
		primaryFoldCrews.mu.Unlock()
	})
}

func TestFoldCrewStartGrowsLanesInPlace(t *testing.T) {
	isolatePrimaryFoldCrews(t)
	tbl := &Table{}
	crew2, err := tbl.startPrimaryCrew(2)
	if err != nil {
		t.Fatalf("startPrimaryCrew(2): %v", err)
	}
	b0 := crew2.lanes[0].builder
	b1 := crew2.lanes[1].builder
	for i := range crew2.lanes {
		if crew2.lanes[i].page != nil || crew2.lanes[i].rows != nil {
			crew2.finish()
			t.Fatal("allocated fallback storage for an unused lane")
		}
	}
	if len(crew2.lanes[0].workPage()) != storeio.CommonPrimaryLeafMaxExtentBytes {
		crew2.finish()
		t.Fatal("short work page")
	}
	p0 := &crew2.lanes[0].workPage()[0]
	r0 := crew2.lanes[0].rowScratch()
	crew2.finish()
	if crew2.table != nil || crew2.base != nil || crew2.visible != nil || crew2.pending != nil {
		t.Fatalf("finish retained table/state references")
	}

	// Requesting more workers grows the cached crew in place without
	// discarding existing lanes or their builder/page backing slices.
	crew4, err := tbl.startPrimaryCrew(4)
	if err != nil {
		t.Fatalf("startPrimaryCrew(4): %v", err)
	}
	defer crew4.finish()
	if crew4 != crew2 {
		t.Fatalf("expected crew reuse, got %p want %p", crew4, crew2)
	}
	if len(crew4.lanes) != 4 || crew4.workers != 4 {
		t.Fatalf("lanes=%d workers=%d, want 4/4", len(crew4.lanes), crew4.workers)
	}
	if crew4.lanes[0].builder != b0 || crew4.lanes[1].builder != b1 {
		t.Fatalf("existing lane builders were replaced on grow")
	}
	if &crew4.lanes[0].workPage()[0] != p0 || crew4.lanes[0].rowScratch() != r0 {
		t.Fatalf("existing lane fallback storage was replaced on grow")
	}
	if len(crew4.leaves) != 0 || cap(crew4.work) < 4 {
		t.Fatalf("unused result slots or short work queue: leaves=%d workCap=%d", len(crew4.leaves), cap(crew4.work))
	}
	// Hold one task on each lane until all four have started. The runner
	// reused from the two-lane crew must see the current slice after growth.
	var seen [4]*primaryFoldLane
	var ready sync.WaitGroup
	ready.Add(len(seen))
	crew4.each(len(seen), func(lane *primaryFoldLane, i int) {
		seen[i] = lane
		ready.Done()
		ready.Wait()
	})
	for i := range seen {
		if seen[i] != &crew4.lanes[i] {
			t.Fatalf("worker %d used a stale lane", i)
		}
	}
	for i := 2; i < 4; i++ {
		if crew4.lanes[i].page != nil || crew4.lanes[i].rows != nil || crew4.lanes[i].builder == nil {
			t.Fatalf("grown lane %d not initialized", i)
		}
	}
}

func TestFoldCrewReleasesTableBorrows(t *testing.T) {
	isolatePrimaryFoldCrews(t)
	var tbl Table
	path, err := vibejson.CompilePointer("/amount")
	if err != nil {
		t.Fatal(err)
	}
	tbl.options.skipIndexes = []vibejson.CompiledPointer{path}
	crew, err := tbl.startPrimaryCrew(2)
	if err != nil {
		t.Fatal(err)
	}
	lane := &crew.lanes[0]
	key := []byte("borrowed")
	lane.changes = []storeio.CompactPrimaryChange{{Key: key}, {Key: key}}
	lane.changes = lane.changes[:1]
	lane.replacements = []storeio.CommonPrimaryUnifiedReplacement{{Key: key, Value: key}}
	crew.lanes[1].changes = make([]storeio.CompactPrimaryChange, 0, 2*storeio.CompactPrimaryStripeMaxRows+1)
	crew.finish()
	// A rejected configuration must leave the same crew usable by another
	// table, without retaining its paths or the previous overlay's rows.
	tbl.options.OpaqueValues = true
	if rejected, err := tbl.startPrimaryCrew(2); err == nil {
		rejected.finish()
		t.Fatal("opaque builder accepted summary paths")
	}
	tbl.options.skipIndexes = nil
	again, err := tbl.startPrimaryCrew(2)
	if err != nil {
		t.Fatal(err)
	}
	defer again.finish()
	if again != crew || !again.lanes[0].builder.MergesColumns() || again.lanes[1].changes != nil {
		t.Fatal("borrowed configuration or oversized change storage survived release")
	}
	lane = &again.lanes[0]
	if len(lane.changes) != 0 || len(lane.replacements) != 0 || cap(lane.changes) < 2 || cap(lane.replacements) < 1 {
		t.Fatal("lost small change buffers or retained a previous wave")
	}
	for i, change := range lane.changes[:cap(lane.changes)] {
		if change.Key != nil || change.Value.Inline != nil {
			t.Fatalf("borrow at %d survived a shorter final wave", i)
		}
	}
	if r := lane.replacements[:1][0]; r.Key != nil || r.Value != nil {
		t.Fatal("retained a replacement")
	}
}

func TestFoldCrewChangeVectorGrowth(t *testing.T) {
	o, bucket, generation := wideFoldBucket(t)
	var out []storeio.CompactPrimaryChange
	gather := func(dst []storeio.CompactPrimaryChange) {
		var err error
		out, err = o.appendBucketChanges(dst, bucket, generation)
		if err != nil || len(out) != int(generation)+1 || string(out[0].Key) != "prefix" ||
			string(out[1].Key) != "k0000" || string(out[generation].Key) != "k0599" {
			t.Fatalf("invalid change vector len=%d err=%v", len(out), err)
		}
	}
	prefix := []storeio.CompactPrimaryChange{{Key: []byte("prefix")}}
	if allocs := alloctest.PerRun(8, func() { gather(prefix) }); allocs > 1 {
		t.Fatalf("cold result grew %g times, want at most once", allocs)
	}
	if allocs := alloctest.PerRun(8, func() { gather(out[:1]) }); allocs != 0 {
		t.Fatalf("warm result allocated %g objects", allocs)
	}
}

// Include the full start/join cycle, keeping only the crew's reusable
// buffers between checkpoints. Helpers never stay alive for reuse.
func BenchmarkFoldCrewRestart(b *testing.B) {
	var tbl Table
	restart := func() {
		crew, err := tbl.startPrimaryCrew(2)
		if err != nil {
			b.Fatal(err)
		}
		crew.finish()
	}
	restart()
	b.ReportAllocs()
	for b.Loop() {
		restart()
	}
}

// Count acquisition, change-vector growth, worker startup and shutdown on
// every iteration. The overlay and its fixed-size integer index leases are warm.
func BenchmarkFoldCrewColdSetup(b *testing.B) {
	isolatePrimaryFoldCrews(b)
	o, bucket, generation := wideFoldBucket(b)
	var tbl Table
	if _, err := o.appendBucketChanges(nil, bucket, generation); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		crew, err := tbl.startPrimaryCrew(2)
		if err != nil {
			b.Fatal(err)
		}
		for i := range crew.lanes[:crew.workers] {
			lane := &crew.lanes[i]
			lane.changes, err = o.appendBucketChanges(lane.changes[:0], bucket, generation)
			if n := len(lane.changes); err != nil || n != int(generation) {
				crew.finish()
				b.Fatalf("changes=%d err=%v", n, err)
			}
		}
		crew.finish()
		if primaryFoldCrews.get(2) != crew {
			b.Fatal("failed to evict the cold crew")
		}
	}
}

// An idle helper may receive more than one assignment. Its goroutine
// identity must never choose the builder, especially for a short tail.
func TestFoldCrewStableAssignments(t *testing.T) {
	isolatePrimaryFoldCrews(t)
	var table Table
	crew, err := table.startPrimaryCrew(4)
	if err != nil {
		t.Fatal(err)
	}
	defer crew.finish()
	for range 32 {
		for _, n := range [...]int{0, 1, 2, 4, 3, 11, 2} {
			var seen [11]int
			crew.each(n, func(lane *primaryFoldLane, i int) {
				seen[i]++
				if i < crew.workers && lane != &crew.lanes[i] {
					t.Errorf("leaf %d ran on a different lane", i)
				}
			})
			for i := range n {
				if seen[i] != 1 {
					t.Fatalf("leaf %d of %d ran %d times", i, n, seen[i])
				}
			}
		}
	}
}
