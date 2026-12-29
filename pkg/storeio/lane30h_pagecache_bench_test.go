package storeio

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func BenchmarkLane30HHotRootAcquire(b *testing.B) {
	file, storeID, refs := newPageCacheFixture(b, 1)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 4 * pageCacheTestPageSize,
		StoreID:       storeID,
		PrefetchQueue: 4,
		Backend:       BackendPortable,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = cache.Close() }()
	ref := refs[0]
	for range 4 {
		l, acquireErr := cache.Acquire(ref)
		if acquireErr != nil {
			b.Fatal(acquireErr)
		}
		l.Release()
	}

	b.Run("Acquire", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var local uint64
			for pb.Next() {
				l, acquireErr := cache.Acquire(ref)
				if acquireErr != nil {
					b.Error(acquireErr)
					return
				}
				local += uint64(l.Payload()[0])
				l.Release()
			}
			sink = local
		})
	})

	b.Run("HintedAcquire", func(b *testing.B) {
		var hint pageCacheFrameHint
		l, acquireErr := cache.acquireFrameHinted(ref, &hint)
		if acquireErr != nil {
			b.Fatal(acquireErr)
		}
		l.Release()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var local uint64
			for pb.Next() {
				l, acquireErr := cache.acquireFrameHinted(ref, &hint)
				if acquireErr != nil {
					b.Error(acquireErr)
					return
				}
				local += uint64(l.Payload()[0])
				l.Release()
			}
			sink = local
		})
	})
}

func BenchmarkLane30HMultiPageHit(b *testing.B) {
	for _, pages := range []int{64, 1024} {
		file, storeID, refs := newPageCacheFixture(b, pages)
		cache, err := NewPageCache(file, PageCacheOptions{
			PageSize:      pageCacheTestPageSize,
			ResidentBytes: int64(pages+16) * pageCacheTestPageSize,
			StoreID:       storeID,
			PrefetchQueue: 4,
			Backend:       BackendPortable,
		})
		if err != nil {
			b.Fatal(err)
		}
		for _, ref := range refs {
			for range 4 {
				l, acquireErr := cache.Acquire(ref)
				if acquireErr != nil {
					b.Fatal(acquireErr)
				}
				l.Release()
			}
		}
		mask := pages - 1
		b.Run(fmt.Sprintf("pages=%d", pages), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var seq atomic.Uint64
			b.RunParallel(func(pb *testing.PB) {
				i := int(seq.Add(1) * 17)
				var local uint64
				for pb.Next() {
					i++
					l, acquireErr := cache.Acquire(refs[i&mask])
					if acquireErr != nil {
						b.Error(acquireErr)
						return
					}
					local += uint64(l.Payload()[0])
					l.Release()
				}
				sink = local
			})
		})
		_ = cache.Close()
	}
}

func TestLane30HPinSlotExactHitsAndNoLeaks(t *testing.T) {
	const pages = 16
	const workers = 16
	const iters = 2000
	file, storeID, refs := newPageCacheFixture(t, pages)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: (pages + 4) * pageCacheTestPageSize,
		StoreID:       storeID,
		PrefetchQueue: 4,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range refs {
		l, acquireErr := cache.Acquire(ref)
		if acquireErr != nil {
			t.Fatal(acquireErr)
		}
		l.Release()
	}
	before := cache.Stats().CacheHits
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				ref := refs[0]
				if i&1 != 0 {
					ref = refs[(id+i)%pages]
				}
				l, acquireErr := cache.Acquire(ref)
				if acquireErr != nil {
					t.Error(acquireErr)
					return
				}
				if l.Payload()[0] == 0xFF {
					t.Error("unexpected payload")
				}
				l.Release()
			}
		}(w)
	}
	wg.Wait()
	stats := cache.Stats()
	if stats.Pins != 0 || stats.PinnedFrames != 0 {
		t.Fatalf("leaked pins: pins=%d frames=%d", stats.Pins, stats.PinnedFrames)
	}
	wantDelta := uint64(workers * iters)
	if got := stats.CacheHits - before; got != wantDelta {
		t.Fatalf("CacheHits delta = %d, want exact %d", got, wantDelta)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
}
