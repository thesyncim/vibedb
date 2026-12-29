package storeio

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func hasGoPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Map, reflect.Slice,
		reflect.Chan, reflect.Func, reflect.Interface, reflect.String:
		return true
	case reflect.Array:
		return hasGoPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if hasGoPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestSwizzledPageSlotSizeAndPointerFree(t *testing.T) {
	typ := reflect.TypeOf(SwizzledPageSlot{})
	if typ.Size() != 8 {
		t.Fatalf("SwizzledPageSlot size = %d bytes, want 8", typ.Size())
	}
	if hasGoPointer(typ) {
		t.Fatal("SwizzledPageSlot must be pointer-free")
	}
}

func TestSwizzledPageSlotPackUnpack(t *testing.T) {
	var nilSlot *SwizzledPageSlot
	if _, _, ok := nilSlot.Load(); ok {
		t.Fatal("nil Load reported ok")
	}
	nilSlot.Store(1, 2)
	nilSlot.Clear()
	if nilSlot.CompareAndClear(1, 2) {
		t.Fatal("nil CompareAndClear reported true")
	}

	var slot SwizzledPageSlot
	if _, _, ok := slot.Load(); ok {
		t.Fatal("zero slot Load reported ok")
	}

	// Minimum valid frame and epoch 0.
	slot.Store(0, 0)
	frame, epoch, ok := slot.Load()
	if !ok || frame != 0 || epoch != 0 {
		t.Fatalf("Load(0, 0) = (%d, %d, %v), want (0, 0, true)", frame, epoch, ok)
	}

	// Max representable frame and max 40-bit epoch.
	slot.Store(swizzledMaxFrame, swizzledEpochMask)
	frame, epoch, ok = slot.Load()
	if !ok || frame != swizzledMaxFrame || epoch != swizzledEpochMask {
		t.Fatalf("Load(max) = (%d, %#x, %v), want (%d, %#x, true)",
			frame, epoch, ok, swizzledMaxFrame, swizzledEpochMask)
	}

	// Epoch wraps cleanly modulo 2^40 without corrupting frame index.
	wrappedEpoch := (uint64(1) << swizzledEpochBits) | 0x12345
	slot.Store(42, wrappedEpoch)
	frame, epoch, ok = slot.Load()
	if !ok || frame != 42 || epoch != 0x12345 {
		t.Fatalf("Load(wrapped) = (%d, %#x, %v), want (42, 0x12345, true)", frame, epoch, ok)
	}

	// CompareAndClear rejects mismatches and out-of-range indices.
	if slot.CompareAndClear(43, 0x12345) {
		t.Fatal("CompareAndClear matched wrong frame")
	}
	if slot.CompareAndClear(42, 0x12346) {
		t.Fatal("CompareAndClear matched wrong epoch")
	}
	if slot.CompareAndClear(-1, 0) || slot.CompareAndClear(swizzledMaxFrame+1, 0) {
		t.Fatal("CompareAndClear matched out-of-range frame")
	}
	if !slot.CompareAndClear(42, wrappedEpoch) {
		t.Fatal("CompareAndClear failed on matching wrapped epoch")
	}
	if _, _, ok := slot.Load(); ok {
		t.Fatal("slot still populated after CompareAndClear")
	}

	// Out-of-range Store clears existing value.
	slot.Store(7, 9)
	slot.Store(-1, 9)
	if _, _, ok := slot.Load(); ok {
		t.Fatal("negative Store did not clear slot")
	}
	slot.Store(7, 9)
	slot.Store(swizzledMaxFrame+1, 9)
	if _, _, ok := slot.Load(); ok {
		t.Fatal("overflow Store did not clear slot")
	}
}

func TestSwizzledPageCacheHitEvictAndRefresh(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 3)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 2 * pageCacheTestPageSize,
		StoreID:       storeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	var slot SwizzledPageSlot
	lease, err := cache.PinSwizzled(&slot, refs[0])
	if err != nil || lease.Payload()[0] != 1 {
		t.Fatalf("initial PinSwizzled = payload %v, err %v", lease.Payload(), err)
	}
	firstFrame := lease.frame
	firstEpoch := lease.epoch
	lease.Release()

	gotFrame, gotEpoch, ok := slot.Load()
	if !ok || gotFrame != firstFrame || gotEpoch != (firstEpoch&swizzledEpochMask) {
		t.Fatalf("slot = (%d, %d, %v), want (%d, %d, true)",
			gotFrame, gotEpoch, ok, firstFrame, firstEpoch&swizzledEpochMask)
	}

	// Remove key from hash directory to prove PinSwizzled bypasses table lookup.
	key0, err := cache.validateRef(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	hash0 := cacheKeyHash(key0)
	cache.mu.Lock()
	cache.removeLocked(hash0, key0)
	cache.mu.Unlock()

	lease, err = cache.PinSwizzled(&slot, refs[0])
	if err != nil || lease.frame != firstFrame || lease.Payload()[0] != 1 {
		t.Fatalf("directory-free PinSwizzled = frame %d payload %v, err %v",
			lease.frame, lease.Payload(), err)
	}
	lease.Release()

	cache.mu.Lock()
	cache.insertLocked(hash0, firstFrame)
	cache.mu.Unlock()

	// Wrong ref against populated slot must fail closed, refresh, and return ref[1].
	lease, err = cache.PinSwizzled(&slot, refs[1])
	if err != nil || lease.Payload()[0] != 2 {
		t.Fatalf("mismatched-ref PinSwizzled = payload %v, err %v", lease.Payload(), err)
	}
	secondFrame := lease.frame
	lease.Release()
	if gotFrame, _, ok := slot.Load(); !ok || gotFrame != secondFrame {
		t.Fatalf("refreshed slot = (%d, %v), want (%d, true)", gotFrame, ok, secondFrame)
	}

	// Invalidate ref[1], then re-pin through stale slot; must reload cleanly.
	if !cache.Invalidate(refs[1]) {
		t.Fatal("expected Invalidate(refs[1]) to succeed")
	}
	lease, err = cache.PinSwizzled(&slot, refs[1])
	if err != nil || lease.Payload()[0] != 2 {
		t.Fatalf("post-invalidate PinSwizzled = payload %v, err %v", lease.Payload(), err)
	}
	lease.Release()

	// Simulate 40-bit epoch wrap collision on slot: must still validate full key & epoch.
	var wrappedSlot SwizzledPageSlot
	wrappedSlot.Store(firstFrame, firstEpoch+(uint64(1)<<swizzledEpochBits))
	lease, err = cache.PinSwizzled(&wrappedSlot, refs[2])
	if err != nil || lease.Payload()[0] != 3 {
		t.Fatalf("wrapped-epoch PinSwizzled = payload %v, err %v", lease.Payload(), err)
	}
	lease.Release()

	// Nil cache and nil slot safety.
	var nilCache *PageCache
	if _, err := nilCache.PinSwizzled(&slot, refs[0]); err != ErrPageCacheClosed {
		t.Fatalf("nil cache PinSwizzled err = %v, want ErrPageCacheClosed", err)
	}
	lease, err = cache.PinSwizzled(nil, refs[0])
	if err != nil || lease.Payload()[0] != 1 {
		t.Fatalf("nil slot PinSwizzled = payload %v, err %v", lease.Payload(), err)
	}
	lease.Release()
}

func TestSwizzledPageCacheZeroAllocsFastPath(t *testing.T) {
	if isRaceBuild() {
		t.Skip("race build disables zero-alloc pool assertions")
	}
	file, storeID, refs := newPageCacheFixture(t, 4)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 4 * pageCacheTestPageSize,
		StoreID:       storeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	var slot SwizzledPageSlot
	lease, err := cache.PinSwizzled(&slot, refs[0])
	if err != nil {
		t.Fatal(err)
	}
	lease.Release()

	allocs := testing.AllocsPerRun(1000, func() {
		l, pinErr := cache.PinSwizzled(&slot, refs[0])
		if pinErr != nil {
			t.Fatal(pinErr)
		}
		sink += uint64(l.Payload()[0])
		l.Release()
	})
	if allocs != 0 {
		t.Fatalf("PinSwizzled warm hit allocs/op = %.2f, want 0", allocs)
	}
}

func TestSwizzledPageCacheConcurrentEvictionStress(t *testing.T) {
	const numPages = 16
	file, storeID, refs := newPageCacheFixture(t, numPages)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		ResidentBytes: 4 * pageCacheTestPageSize, // forces constant eviction
		StoreID:       storeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	slots := make([]SwizzledPageSlot, numPages)
	const workers = 6
	const iters = 250
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				idx := (id*31 + i) % numPages
				ref := refs[idx]
				want := byte(idx + 1)
				if i%19 == 0 {
					cache.Invalidate(ref)
				}
				lease, pinErr := cache.PinSwizzled(&slots[idx], ref)
				if pinErr == ErrPageCachePinned {
					continue
				}
				if pinErr != nil {
					t.Errorf("worker %d iter %d: PinSwizzled(%d) err = %v", id, i, idx, pinErr)
					return
				}
				if got := lease.Payload()[0]; got != want {
					lease.Release()
					t.Errorf("worker %d iter %d: ref %d payload[0] = %d, want %d", id, i, idx, got, want)
					return
				}
				lease.Release()
			}
		}(w)
	}
	wg.Wait()
}

func BenchmarkSwizzledVsDirectoryLookup(b *testing.B) {
	for _, count := range []int{1, 64} {
		file, storeID, refs := newPageCacheFixture(b, count)
		cache, err := NewPageCache(file, PageCacheOptions{
			PageSize:      pageCacheTestPageSize,
			ResidentBytes: int64(count+4) * pageCacheTestPageSize,
			StoreID:       storeID,
		})
		if err != nil {
			b.Fatal(err)
		}
		slots := make([]SwizzledPageSlot, count)
		for i, ref := range refs {
			l, pinErr := cache.PinSwizzled(&slots[i], ref)
			if pinErr != nil {
				b.Fatal(pinErr)
			}
			l.Release()
		}
		prefix := fmt.Sprintf("pages=%d", count)
		b.Run(prefix+"/DirectoryAcquire", func(b *testing.B) {
			b.ReportAllocs()
			var local uint64
			for b.Loop() {
				for _, ref := range refs {
					l, acquireErr := cache.Acquire(ref)
					if acquireErr != nil {
						b.Fatal(acquireErr)
					}
					local += uint64(l.Payload()[0])
					l.Release()
				}
			}
			sink += local
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, b.N*count)), "ns/pin")
		})
		b.Run(prefix+"/PinSwizzled", func(b *testing.B) {
			b.ReportAllocs()
			var local uint64
			for b.Loop() {
				for i, ref := range refs {
					l, pinErr := cache.PinSwizzled(&slots[i], ref)
					if pinErr != nil {
						b.Fatal(pinErr)
					}
					local += uint64(l.Payload()[0])
					l.Release()
				}
			}
			sink += local
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(max(1, b.N*count)), "ns/pin")
		})
		if err := cache.Close(); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("parallel_single/DirectoryAcquire", func(b *testing.B) {
		file, storeID, refs := newPageCacheFixture(b, 1)
		cache, err := NewPageCache(file, PageCacheOptions{
			PageSize:      pageCacheTestPageSize,
			ResidentBytes: 2 * pageCacheTestPageSize,
			StoreID:       storeID,
		})
		if err != nil {
			b.Fatal(err)
		}
		ref := refs[0]
		l, err := cache.Acquire(ref)
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var local uint64
			for pb.Next() {
				lease, acquireErr := cache.Acquire(ref)
				if acquireErr != nil {
					b.Error(acquireErr)
					return
				}
				local += uint64(lease.Payload()[0])
				lease.Release()
			}
			_ = local
		})
		if err := cache.Close(); err != nil {
			b.Fatal(err)
		}
	})
	b.Run("parallel_single/PinSwizzled", func(b *testing.B) {
		file, storeID, refs := newPageCacheFixture(b, 1)
		cache, err := NewPageCache(file, PageCacheOptions{
			PageSize:      pageCacheTestPageSize,
			ResidentBytes: 2 * pageCacheTestPageSize,
			StoreID:       storeID,
		})
		if err != nil {
			b.Fatal(err)
		}
		ref := refs[0]
		var slot SwizzledPageSlot
		l, err := cache.PinSwizzled(&slot, ref)
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var local uint64
			for pb.Next() {
				lease, pinErr := cache.PinSwizzled(&slot, ref)
				if pinErr != nil {
					b.Error(pinErr)
					return
				}
				local += uint64(lease.Payload()[0])
				lease.Release()
			}
			_ = local
		})
		if err := cache.Close(); err != nil {
			b.Fatal(err)
		}
	})
}
