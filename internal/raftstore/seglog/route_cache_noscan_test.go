package seglog

import (
	"runtime"
	"testing"
	"time"
	"unsafe"
)

func TestRouteCacheNoscanZeroAllocsAndEviction(t *testing.T) {
	if sz := unsafe.Sizeof(routeCacheSlot{}); sz != 32 {
		t.Fatalf("routeCacheSlot size=%d, want 32 (pointer-free)", sz)
	}
	var c RouteCache
	if err := c.Reserve(64, 4); err != nil {
		t.Fatal(err)
	}
	// Insert 128 distinct blocks to exercise eviction + backward-shift delete.
	var dec [2]routeEntry
	for i := range uint32(128) {
		dec[0] = routeEntry{Term: uint64(i + 1), ExtentID: uint64(i)}
		dec[1] = routeEntry{Term: uint64(i + 2), ExtentID: uint64(i)}
		c.put(1, 7, i, dec[:])
	}
	// First 64 should be evicted; last 64 should hit with exact contents.
	for i := range uint32(64) {
		if _, ok := c.get(1, 7, i); ok {
			t.Fatalf("expected ordinal %d evicted", i)
		}
	}
	for i := uint32(64); i < 128; i++ {
		got, ok := c.get(1, 7, i)
		if !ok || len(got) != 2 || got[0].Term != uint64(i+1) {
			t.Fatalf("ordinal %d: ok=%v got=%v", i, ok, got)
		}
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, ok := c.get(1, 7, 100); !ok {
			t.Fatal("expected hit")
		}
		if _, ok := c.get(1, 7, 999); ok {
			t.Fatal("expected miss")
		}
	}); a != 0 {
		t.Fatalf("RouteCache.get allocated %v times warm, want 0", a)
	}
}

func TestRouteCacheGCPauseReport(t *testing.T) {
	const slots = 65536
	type legacySlot struct {
		segmentID, groupID uint64
		ordinal            uint32
		used               bool
		stamp              uint64
		entries            []routeEntry
	}
	measure := func(label string, build func() any) {
		runtime.GC()
		keep := build()
		var best time.Duration
		for i := range 3 {
			start := time.Now()
			runtime.GC()
			d := time.Since(start)
			if i == 0 || d < best {
				best = d
			}
		}
		runtime.KeepAlive(keep)
		t.Logf("%-12s | slots=%d | best runtime.GC()=%v", label, slots, best)
	}
	measure("legacy-slice", func() any {
		arena := make([]routeEntry, slots)
		list := make([]legacySlot, slots)
		for i := range list {
			list[i] = legacySlot{segmentID: 1, groupID: 1, ordinal: uint32(i), used: true, stamp: uint64(i + 1), entries: arena[i : i+1]}
		}
		return list
	})
	measure("noscan-slot", func() any {
		var c RouteCache
		if err := c.Reserve(slots, 1); err != nil {
			t.Fatal(err)
		}
		var e [1]routeEntry
		for i := range slots {
			e[0] = routeEntry{Term: uint64(i + 1)}
			c.put(1, 1, uint32(i), e[:])
		}
		return &c
	})
}

func BenchmarkRouteCacheLookup(b *testing.B) {
	const slots = 256
	var e [1]routeEntry
	e[0] = routeEntry{Term: 1}
	b.Run("LinearScan", func(b *testing.B) {
		type legacySlot struct {
			segmentID, groupID uint64
			ordinal            uint32
			used               bool
			stamp              uint64
			entries            []routeEntry
		}
		arena := make([]routeEntry, slots)
		list := make([]legacySlot, slots)
		for i := range list {
			arena[i].Term = 1
			list[i] = legacySlot{segmentID: 1, groupID: 7, ordinal: uint32(i), used: true, stamp: uint64(i + 1), entries: arena[i : i+1]}
		}
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint64
		for i := range b.N {
			ord := uint32(i & (slots - 1))
			for j := range list {
				if list[j].used && list[j].segmentID == 1 && list[j].groupID == 7 && list[j].ordinal == ord {
					sink += list[j].entries[0].Term
					break
				}
			}
		}
		if sink == 0 {
			b.Fatal("empty sink")
		}
	})
	b.Run("NoscanHashO1", func(b *testing.B) {
		var c RouteCache
		if err := c.Reserve(slots, 1); err != nil {
			b.Fatal(err)
		}
		for i := range slots {
			c.put(1, 7, uint32(i), e[:])
		}
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint64
		for i := range b.N {
			if got, ok := c.get(1, 7, uint32(i&(slots-1))); ok {
				sink += got[0].Term
			}
		}
		if sink == 0 {
			b.Fatal("empty sink")
		}
	})
}
