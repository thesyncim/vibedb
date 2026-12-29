package storeio

import (
	"runtime"
	"testing"
)

func TestPageCacheMarkUnreachableWriteAndSelfPinned(t *testing.T) {
	cache, refs := newTwoSlotReadyPageCache(t)
	defer func() {
		if err := cache.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	// Self-pinned via sharded reader pin slot: MarkUnreachable must doom promptly
	// and release when the lease closes.
	lease, err := cache.Acquire(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	cache.MarkUnreachable(refs[:1])
	key0, err := cache.validateRef(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	cache.mu.Lock()
	idx0, ok := cache.lookupLocked(cacheKeyHash(key0), key0)
	if !ok {
		cache.mu.Unlock()
		t.Fatal("pinned frame disappeared before release")
	}
	if cache.frameAt(idx0).flags.Load()&pageCacheFrameDoomed == 0 {
		cache.mu.Unlock()
		t.Fatal("expected MarkUnreachable to doom pinned frame")
	}
	cache.mu.Unlock()

	lease.Release()
	cache.mu.Lock()
	if _, ok := cache.lookupLocked(cacheKeyHash(key0), key0); ok {
		cache.mu.Unlock()
		t.Fatal("doomed frame was not released on final unpin")
	}
	cache.mu.Unlock()

	// Write-pinned frame: MarkUnreachable must skip drainFramePins entirely and
	// doom the frame immediately.
	key1, err := cache.validateRef(refs[1])
	if err != nil {
		t.Fatal(err)
	}
	cache.mu.Lock()
	idx1, ok := cache.lookupLocked(cacheKeyHash(key1), key1)
	if !ok {
		cache.mu.Unlock()
		t.Fatal("refs[1] missing from cache")
	}
	cache.frameAt(idx1).flags.Or(pageCacheFrameWritePinned)
	cache.mu.Unlock()

	cache.MarkUnreachable(refs[1:2])

	cache.mu.Lock()
	flags := cache.frameAt(idx1).flags.Load()
	cache.frameAt(idx1).flags.Store(flags &^ pageCacheFrameWritePinned)
	cache.mu.Unlock()
	if flags&pageCacheFrameDoomed == 0 {
		t.Fatal("expected MarkUnreachable to doom write-pinned frame")
	}
}

func BenchmarkMarkUnreachablePinned(b *testing.B) {
	file, storeID, refs := newPageCacheFixture(b, 2)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:        pageCacheTestPageSize,
		MaxPageSize:     pageCacheTestPageSize * 2,
		ResidentBytes:   pageCacheTestPageSize * 2,
		StoreID:         storeID,
		ReadConcurrency: 1,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = cache.Close() }()
	lease, err := cache.Acquire(refs[0])
	if err != nil {
		b.Fatal(err)
	}
	defer lease.Release()
	one := refs[:1]
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cache.MarkUnreachable(one)
	}
}

func TestPageCachePinSlotZeroAllocsAfterGC(t *testing.T) {
	cache, refs := newTwoSlotReadyPageCache(t)
	defer func() {
		if err := cache.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	ref := refs[0]
	runtime.GC()
	allocs := testing.AllocsPerRun(50, func() {
		lease, err := cache.Acquire(ref)
		if err != nil {
			t.Fatal(err)
		}
		lease.Release()
	})
	if allocs != 0 {
		t.Fatalf("warm Acquire+Release allocated %v times after GC, want 0", allocs)
	}
}

func TestPageCachePinSlotUncontendedAndContendedTransition(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 6)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 8 * pageCacheTestPageSize,
		StoreID:       storeID,
		PrefetchQueue: 4,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cache.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	for _, ref := range refs {
		l, err := cache.Acquire(ref)
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	before := cache.Stats().CacheHits

	// Depth-1 uncontended acquisitions stay on the unpooled fast path.
	for range 16 {
		l, err := cache.Acquire(refs[0])
		if err != nil {
			t.Fatal(err)
		}
		if l.pinSlot&pageCachePinSlotUnpooledBit == 0 {
			t.Fatalf("expected unpooled pin slot on uncontended hit, got %d", l.pinSlot)
		}
		l.Release()
	}
	if cache.pinContended.Load() {
		t.Fatal("pinContended latched true on uncontended depth-1 hits")
	}

	// Overlapping acquisitions across 5 leases latch pinContended and remain exact.
	held := make([]PageLease, 5)
	for i := range held {
		l, err := cache.Acquire(refs[i])
		if err != nil {
			t.Fatal(err)
		}
		held[i] = l
	}
	if !cache.pinContended.Load() {
		t.Fatal("expected pinContended to latch true once unpooled probe slots filled")
	}
	for i := range held {
		held[i].Release()
	}

	// Contended path stays zero-alloc immediately after GC.
	runtime.GC()
	allocs := testing.AllocsPerRun(50, func() {
		l, err := cache.Acquire(refs[0])
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	})
	if allocs != 0 {
		t.Fatalf("contended Acquire+Release allocated %v times after GC, want 0", allocs)
	}

	stats := cache.Stats()
	if stats.Pins != 0 || stats.PinnedFrames != 0 {
		t.Fatalf("leaked pins: pins=%d frames=%d", stats.Pins, stats.PinnedFrames)
	}
	wantHits := uint64(16 + len(held) + 51) // AllocsPerRun runs 1 warmup + 50 measured
	if got := stats.CacheHits - before; got != wantHits {
		t.Fatalf("CacheHits delta = %d, want %d", got, wantHits)
	}
}
