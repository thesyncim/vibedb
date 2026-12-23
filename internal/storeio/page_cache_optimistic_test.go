package storeio

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
)

func TestPageCacheShardedZeroAllocs(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 2)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 4 * pageCacheTestPageSize,
		StoreID:       storeID,
		PrefetchQueue: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	// Warm both pages and record exact baseline payload.
	l0, err := cache.Acquire(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(l0.Payload())
	l0.Release()

	// Warm pool token so steady-state hit measurement checks true hot cost.
	lWarm, err := cache.Acquire(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	lWarm.Release()
	beforeHits := cache.Stats().CacheHits

	const runs = 100
	if a := testing.AllocsPerRun(runs, func() {
		l, acquireErr := cache.Acquire(refs[0])
		if acquireErr != nil {
			t.Fatal(acquireErr)
		}
		if l.Payload()[0] != want[0] {
			t.Fatal("payload mismatch")
		}
		l.Release()
	}); a != 0 {
		t.Fatalf("warm Acquire/Release allocated %v times, want 0", a)
	}

	dst := make([]byte, len(want))
	if a := testing.AllocsPerRun(runs, func() {
		_, n, readErr := cache.ReadInto(refs[0], dst)
		if readErr != nil || n != len(want) || dst[0] != want[0] {
			t.Fatalf("ReadInto: n=%d err=%v", n, readErr)
		}
	}); a != 0 {
		t.Fatalf("warm ReadInto allocated %v times, want 0", a)
	}

	afterStats := cache.Stats()
	if afterStats.Pins != 0 || afterStats.PinnedFrames != 0 {
		t.Fatalf("leaked pins: pins=%d frames=%d", afterStats.Pins, afterStats.PinnedFrames)
	}
	if afterStats.CacheHits <= beforeHits {
		t.Fatalf("expected CacheHits > %d, got %d", beforeHits, afterStats.CacheHits)
	}
	// Exact check: AllocsPerRun runs 1 warmup + runs iterations per call.
	if got, wantDelta := afterStats.CacheHits-beforeHits, uint64(2*(runs+1)); got != wantDelta {
		t.Fatalf("CacheHits delta = %d, want exact %d", got, wantDelta)
	}
}

func TestPageCacheShardedConcurrentStress(t *testing.T) {
	const pages = 12
	file, storeID, refs := newPageCacheFixture(t, pages)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 4 * pageCacheTestPageSize, // tight cache forces eviction!
		StoreID:       storeID,
		PrefetchQueue: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	var done atomic.Bool
	var wg sync.WaitGroup
	// 16 readers mix Acquire/Release, ReadInto, and hot-root contention.
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := make([]byte, pageCacheTestPageSize)
			i := g
			for !done.Load() {
				ref := refs[0]
				if i%3 != 0 {
					ref = refs[i%pages]
				}
				i++
				if i%2 == 0 {
					l, err := cache.Acquire(ref)
					if err == nil {
						_ = l.Payload()[0]
						l.Release()
					}
				} else {
					_, _, _ = cache.ReadInto(ref, dst)
				}
			}
		}()
	}
	// Concurrent invalidation + reclaim.
	for round := range 40 {
		cache.Invalidate(refs[round%pages])
		if round%5 == 0 {
			cache.ReclaimClean(pageCacheTestPageSize)
		}
		_ = cache.Stats()
	}
	done.Store(true)
	wg.Wait()
	if stats := cache.Stats(); stats.Pins != 0 || stats.PinnedFrames != 0 {
		t.Fatalf("leaked pins after stress: pins=%d frames=%d", stats.Pins, stats.PinnedFrames)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkPageCacheWorkingSetParallel(b *testing.B) {
	const pages = 64
	file, storeID, refs := newPageCacheFixture(b, pages)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: (pages + 4) * pageCacheTestPageSize,
		StoreID:       storeID,
		PrefetchQueue: 4,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer cache.Close()
	for _, ref := range refs {
		l, acquireErr := cache.Acquire(ref)
		if acquireErr != nil {
			b.Fatal(acquireErr)
		}
		l.Release()
	}
	b.Run("Acquire", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			i := int(seq.Add(1))
			var local uint64
			for pb.Next() {
				i++
				l, acquireErr := cache.Acquire(refs[i%pages])
				if acquireErr != nil {
					b.Error(acquireErr)
					return
				}
				local += uint64(l.Payload()[0])
				l.Release()
			}
			_ = local
		})
	})
	b.Run("ReadInto", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var seq atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			dst := make([]byte, pageCacheTestPageSize)
			i := int(seq.Add(1))
			var local uint64
			for pb.Next() {
				i++
				_, n, readErr := cache.ReadInto(refs[i%pages], dst)
				if readErr != nil || n == 0 {
					b.Error(readErr)
					return
				}
				local += uint64(dst[0])
			}
			_ = local
		})
	})
}
