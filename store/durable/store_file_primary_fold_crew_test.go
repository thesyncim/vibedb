package durable

import (
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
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
		work:   make(chan bool, 2),
	}
	c4 := &primaryFoldCrew{
		lanes:  make([]primaryFoldLane, 4),
		leaves: make([]primaryFoldSlot, 4*primaryFoldLeavesPerWorker),
		work:   make(chan bool, 4),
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

func TestFoldCrewStartGrowsLanesInPlace(t *testing.T) {
	// Save and isolate global cache for deterministic assertion.
	primaryFoldCrews.mu.Lock()
	saved := primaryFoldCrews.crews
	primaryFoldCrews.crews = nil
	primaryFoldCrews.mu.Unlock()
	defer func() {
		primaryFoldCrews.mu.Lock()
		primaryFoldCrews.crews = saved
		primaryFoldCrews.mu.Unlock()
	}()

	tbl := &Table{}
	crew2, err := tbl.startPrimaryCrew(2)
	if err != nil {
		t.Fatalf("startPrimaryCrew(2): %v", err)
	}
	b0 := crew2.lanes[0].builder
	b1 := crew2.lanes[1].builder
	p0 := &crew2.lanes[0].page[0]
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
	if &crew4.lanes[0].page[0] != p0 {
		t.Fatalf("existing lane page buffer was replaced on grow")
	}
	if len(crew4.leaves) < 4*primaryFoldLeavesPerWorker || cap(crew4.work) < 4 {
		t.Fatalf("crew leaves/work not grown: leaves=%d workCap=%d", len(crew4.leaves), cap(crew4.work))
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
		if !slices.Contains(seen[:], &crew4.lanes[i]) {
			t.Fatalf("worker %d used a stale lane", i)
		}
	}
	for i := 2; i < 4; i++ {
		if len(crew4.lanes[i].page) != storeio.CommonPrimaryLeafMaxExtentBytes || crew4.lanes[i].rows == nil || crew4.lanes[i].builder == nil {
			t.Fatalf("grown lane %d not initialized", i)
		}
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
