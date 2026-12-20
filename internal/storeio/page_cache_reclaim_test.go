package storeio

import (
	"bytes"
	"errors"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestPageCacheReclaimCleanSkipsWritePinnedAndPrefersColdFrames(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 6)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:        pageCacheTestPageSize,
		ResidentBytes:   6 * pageCacheTestPageSize,
		StoreID:         storeID,
		ReadConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	// 1. Write-pinned frame protection across the MarkDurable -> releaseFrameWrite window:
	// MarkDurable clears frame.dirty while pageCacheFrameWritePinned is still set.
	// ReclaimClean MUST NOT evict or MADV_DONTNEED-zero that frame until
	// releaseFrameWrite clears pageCacheFrameWritePinned.
	wpRef := PageRef{
		Offset:     uint64(10 * pageCacheTestPageSize),
		LogicalID:  100,
		Generation: 5,
		Length:     pageCacheTestPageSize,
		Kind:       PageOverflow,
	}
	wpIdx, wpBuf, err := cache.reserveDirtyFrame(wpRef, 5)
	if err != nil {
		t.Fatalf("reserveDirtyFrame: %v", err)
	}
	wpHeader := PageHeader{
		StoreID:       storeID,
		Generation:    wpRef.Generation,
		LogicalID:     wpRef.LogicalID,
		PageSize:      wpRef.Length,
		PayloadLength: 32,
		Kind:          wpRef.Kind,
	}
	payload, err := InitPage(wpBuf, wpHeader)
	if err != nil {
		t.Fatal(err)
	}
	for i := range payload {
		payload[i] = 0x5a
	}
	if _, err := SealPage(wpBuf); err != nil {
		t.Fatal(err)
	}
	if err := cache.sealDirtyFrame(wpIdx, wpRef, 5, wpHeader, wpBuf); err != nil {
		t.Fatalf("sealDirtyFrame: %v", err)
	}
	// Simulate MarkDurable running before committer releases the write pin.
	cache.MarkDurable(5)
	if reclaimed := cache.ReclaimClean(1 << 20); reclaimed != 0 {
		t.Fatalf("ReclaimClean evicted %d bytes from write-pinned frame after MarkDurable", reclaimed)
	}
	// Verify the frame is still intact and unzeroed.
	lease, err := cache.Acquire(wpRef)
	if err != nil {
		t.Fatalf("Acquire write-pinned frame after ReclaimClean: %v", err)
	}
	if got := lease.Payload()[0]; got != 0x5a {
		lease.Release()
		t.Fatalf("write-pinned payload corrupted: got %#x, want 0x5a", got)
	}
	lease.Release()

	// Once releaseFrameWrite clears pageCacheFrameWritePinned, ReclaimClean can reclaim it.
	cache.releaseFrameWrite(Write{
		Offset:       int64(wpRef.Offset),
		Length:       wpRef.Length,
		frameIndex:   uint32(wpIdx),
		kind:         wpRef.Kind,
		pendingFlags: pendingWriteFrameNative,
	}, wpRef.Generation)
	if reclaimed := cache.ReclaimClean(1 << 20); reclaimed != pageCacheTestPageSize {
		t.Fatalf("ReclaimClean after releaseFrameWrite = %d, want %d", reclaimed, pageCacheTestPageSize)
	}

	// 2. Cold-first eviction: unreferenced frames must be evicted before hot
	// (referenced) frames, and hot frames keep their referenced bit intact when
	// cold eviction already satisfies targetBytes.
	for i := range 4 {
		l, err := cache.Acquire(refs[i])
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	// Mark frames holding refs[0] and refs[1] as hot (referenced=true), and
	// frames holding refs[2] and refs[3] as cold (referenced=false), with clock
	// hand pointing at refs[0]'s frame so a naive scan would evict hot frames first.
	hotFrames := make([]int, 2)
	cache.mu.Lock()
	for i := range 4 {
		key, err := cache.validateRef(refs[i])
		if err != nil {
			cache.mu.Unlock()
			t.Fatal(err)
		}
		idx, ok := cache.lookupLocked(cacheKeyHash(key), key)
		if !ok {
			cache.mu.Unlock()
			t.Fatalf("ref %d missing from cache", i)
		}
		if i < 2 {
			cache.frameAt(idx).referenced.Store(true)
			hotFrames[i] = idx
		} else {
			cache.frameAt(idx).referenced.Store(false)
		}
	}
	cache.hand = hotFrames[0]
	cache.mu.Unlock()

	reclaimed := cache.ReclaimClean(2 * pageCacheTestPageSize)
	if reclaimed != 2*pageCacheTestPageSize {
		t.Fatalf("cold-first ReclaimClean = %d, want %d", reclaimed, 2*pageCacheTestPageSize)
	}
	readsBefore := cache.Stats().PageReads
	for i := range 2 {
		l, err := cache.Acquire(refs[i])
		if err != nil {
			t.Fatalf("hot ref %d Acquire: %v", i, err)
		}
		l.Release()
	}
	if readsAfter := cache.Stats().PageReads; readsAfter != readsBefore {
		t.Fatalf("hot referenced frames were evicted before cold frames: page reads grew %d -> %d",
			readsBefore, readsAfter)
	}
	// Second ReclaimClean must fall back to Pass 1 and reclaim the hot frames.
	if reclaimed := cache.ReclaimClean(2 * pageCacheTestPageSize); reclaimed != 2*pageCacheTestPageSize {
		t.Fatalf("hot fallback ReclaimClean = %d, want %d", reclaimed, 2*pageCacheTestPageSize)
	}
	if stats := cache.Stats(); stats.ReadyFrames != 0 || stats.ReservedBytes != 0 {
		t.Fatalf("cache not empty after reclaiming all clean frames: %+v", stats)
	}
}

func TestPageCacheReclaimCleanConcurrentRacesUnderRaceDetector(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 12)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:        pageCacheTestPageSize,
		ResidentBytes:   16 * pageCacheTestPageSize,
		StoreID:         storeID,
		ReadConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	stop := make(chan struct{})
	var errCount atomic.Int32
	var wg sync.WaitGroup

	// Concurrent ReclaimClean hammer.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			cache.ReclaimClean(4 * pageCacheTestPageSize)
			runtime.Gosched()
		}
	}()

	// Concurrent readers acquiring and releasing both cached and evicted pages.
	for r := range 2 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				ref := refs[(worker*3+i)%len(refs)]
				l, err := cache.Acquire(ref)
				if err != nil {
					if errors.Is(err, ErrPageCachePinned) {
						runtime.Gosched()
						continue
					}
					errCount.Add(1)
					t.Errorf("reader %d Acquire: %v", worker, err)
					return
				}
				want := byte(((worker*3 + i) % len(refs)) + 1)
				if got := l.Payload()[0]; got != want {
					l.Release()
					errCount.Add(1)
					t.Errorf("reader %d payload = %d, want %d", worker, got, want)
					return
				}
				l.Release()
			}
		}(r)
	}

	// Writer + simulated committer worker cycling reserveDirtyFrame ->
	// sealDirtyFrame -> lock frame.lock & inspect dirty/CRC -> MarkDurable ->
	// (ReclaimClean race window!) -> releaseFrameWrite.
	const iterations = 150
	for gen := uint64(2); gen < 2+iterations; gen++ {
		ref := PageRef{
			Offset:     uint64((20 + int(gen%4)) * pageCacheTestPageSize),
			LogicalID:  500 + gen,
			Generation: gen,
			Length:     pageCacheTestPageSize,
			Kind:       PageOverflow,
		}
		idx, buf, err := cache.reserveDirtyFrame(ref, gen)
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("gen %d reserveDirtyFrame: %v", gen, err)
		}
		header := PageHeader{
			StoreID:       storeID,
			Generation:    ref.Generation,
			LogicalID:     ref.LogicalID,
			PageSize:      ref.Length,
			PayloadLength: 32,
			Kind:          ref.Kind,
		}
		payload, err := InitPage(buf, header)
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
		marker := byte(gen%251 + 1)
		payload[0] = marker
		if _, err := SealPage(buf); err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
		if err := cache.sealDirtyFrame(idx, ref, gen, header, buf); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("gen %d sealDirtyFrame: %v", gen, err)
		}

		// Simulate committer_worker.lockFrameWrites holding ONLY frame.lock
		// (without c.mu) while reading frame.dirty, frame.loadKey(), and page bytes.
		frame := cache.frameAt(idx)
		frame.lock.Lock()
		if frame.state.Load() != uint32(pageCacheReady) ||
			frame.dirty != gen ||
			frame.flags.Load()&pageCacheFrameWritePinned == 0 ||
			frame.generation.Load() != gen {
			frame.lock.Unlock()
			close(stop)
			wg.Wait()
			t.Fatalf("gen %d write-pinned frame unexpectedly mutated before MarkDurable", gen)
		}
		pageBytes := cache.extentBytes(idx, ref.Length)
		if _, openedPayload, openErr := OpenPage(pageBytes); openErr != nil || openedPayload[0] != marker {
			frame.lock.Unlock()
			close(stop)
			wg.Wait()
			t.Fatalf("gen %d write-pinned page corrupted before MarkDurable: err=%v byte=%d want=%d",
				gen, openErr, openedPayload, marker)
		}
		frame.lock.Unlock()

		// Now clear dirty while keeping write-pin held — the exact window where
		// buggy ReclaimClean would race and MADV_DONTNEED-zero the frame.
		cache.MarkDurable(gen)
		runtime.Gosched()

		frame.lock.Lock()
		if frame.state.Load() != uint32(pageCacheReady) ||
			frame.flags.Load()&pageCacheFrameWritePinned == 0 ||
			frame.generation.Load() != gen {
			frame.lock.Unlock()
			close(stop)
			wg.Wait()
			t.Fatalf("gen %d write-pinned frame evicted in MarkDurable->releaseFrameWrite window", gen)
		}
		if _, openedPayload, openErr := OpenPage(cache.extentBytes(idx, ref.Length)); openErr != nil || openedPayload[0] != marker {
			frame.lock.Unlock()
			close(stop)
			wg.Wait()
			t.Fatalf("gen %d write-pinned frame zeroed/corrupted in MarkDurable->releaseFrameWrite window: err=%v",
				gen, openErr)
		}
		frame.lock.Unlock()

		cache.releaseFrameWrite(Write{
			Offset:       int64(ref.Offset),
			Length:       ref.Length,
			frameIndex:   uint32(idx),
			kind:         ref.Kind,
			pendingFlags: pendingWriteFrameNative,
		}, gen)
	}

	close(stop)
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("concurrent workers reported %d errors", errCount.Load())
	}
}

func TestReplaceLeasedCanonicalDirtyErrChangedDoesNotStrandExclusive(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "page-cache-inplace-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	storeID := [16]byte{11, 22, 33, 44, 55, 66, 77, 88, 99, 10, 20, 30, 40, 50, 60, 70}
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:        pageCacheTestPageSize,
		ResidentBytes:   4 * pageCacheTestPageSize,
		StoreID:         storeID,
		ReadConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	for _, bufferedOwned := range []bool{false, true} {
		name := "writePinned"
		if bufferedOwned {
			name = "bufferedOwned"
		}
		t.Run(name, func(t *testing.T) {
			gen := uint64(2)
			if bufferedOwned {
				gen = 3
			}
			ref := PageRef{
				Offset:     uint64((4 + gen) * pageCacheTestPageSize),
				LogicalID:  200 + gen,
				Generation: gen,
				Length:     pageCacheTestPageSize,
				Kind:       PageOverflow,
			}
			var frameIdx int
			if bufferedOwned {
				page := newPageCacheTestPage(t, storeID, ref, 0x33)
				if err := cache.AdmitBufferedDirty(ref, page, gen); err != nil {
					t.Fatalf("AdmitBufferedDirty: %v", err)
				}
			} else {
				var buf []byte
				frameIdx, buf, err = cache.reserveDirtyFrame(ref, gen)
				if err != nil {
					t.Fatalf("reserveDirtyFrame: %v", err)
				}
				hdr := PageHeader{
					StoreID:       storeID,
					Generation:    ref.Generation,
					LogicalID:     ref.LogicalID,
					PageSize:      ref.Length,
					PayloadLength: 32,
					Kind:          ref.Kind,
				}
				payload, err := InitPage(buf, hdr)
				if err != nil {
					t.Fatal(err)
				}
				payload[0] = 0x33
				if _, err := SealPage(buf); err != nil {
					t.Fatal(err)
				}
				if err := cache.sealDirtyFrame(frameIdx, ref, gen, hdr, buf); err != nil {
					t.Fatalf("sealDirtyFrame: %v", err)
				}
			}

			lease, err := cache.Acquire(ref)
			if err != nil {
				t.Fatalf("Acquire: %v", err)
			}
			frameIdx = lease.frame
			valueOff, ok := lease.OffsetOf(lease.Payload()[:4])
			if !ok {
				lease.Release()
				t.Fatal("OffsetOf returned false")
			}

			// 1. Mismatched `before` must return ErrCanonicalPageChanged AND restore
			// frame.state to pageCacheReady (never strand in pageCacheExclusive!).
			wrongBefore := []byte{0xff, 0xff, 0xff, 0xff}
			after := []byte{0x77, 0x78, 0x79, 0x7a}
			if _, err := cache.ReplaceLeasedCanonicalDirty(
				&lease, ref, ref, valueOff, wrongBefore, after, gen+1,
			); !errors.Is(err, ErrCanonicalPageChanged) {
				lease.Release()
				t.Fatalf("ReplaceLeasedCanonicalDirty(wrong before) = %v, want %v", err, ErrCanonicalPageChanged)
			}
			if gotState := cache.frameAt(frameIdx).state.Load(); gotState != uint32(pageCacheReady) {
				lease.Release()
				t.Fatalf("frame state after ErrCanonicalPageChanged = %d, want pageCacheReady (%d)",
					gotState, pageCacheReady)
			}

			// 2. Subsequent Acquire must succeed immediately and observe intact original bytes.
			secondLease, err := cache.Acquire(ref)
			if err != nil {
				lease.Release()
				t.Fatalf("Acquire after ErrCanonicalPageChanged: %v", err)
			}
			if got := secondLease.Payload()[0]; got != 0x33 {
				secondLease.Release()
				lease.Release()
				t.Fatalf("payload after ErrCanonicalPageChanged = %#x, want 0x33", got)
			}

			// 3. While secondLease holds a concurrent pin (pins == 2), replacement
			// must return ErrCanonicalPageBusy and keep pageCacheReady.
			exactBefore := append([]byte(nil), lease.Payload()[:4]...)
			if _, err := cache.ReplaceLeasedCanonicalDirty(
				&lease, ref, ref, valueOff, exactBefore, after, gen+1,
			); !errors.Is(err, ErrCanonicalPageBusy) {
				secondLease.Release()
				lease.Release()
				t.Fatalf("ReplaceLeasedCanonicalDirty(pinned) = %v, want %v", err, ErrCanonicalPageBusy)
			}
			if gotState := cache.frameAt(frameIdx).state.Load(); gotState != uint32(pageCacheReady) {
				secondLease.Release()
				lease.Release()
				t.Fatalf("frame state after ErrCanonicalPageBusy = %d, want pageCacheReady", gotState)
			}
			secondLease.Release()

			// 4. With sole resolving lease (pins == 1) and matching before bytes,
			// replacement must succeed, mark needs-reseal, and leave pageCacheReady.
			prevDirty, err := cache.ReplaceLeasedCanonicalDirty(
				&lease, ref, ref, valueOff, exactBefore, after, gen+1,
			)
			if err != nil || prevDirty != gen {
				lease.Release()
				t.Fatalf("ReplaceLeasedCanonicalDirty(valid) = (prev=%d, err=%v), want (%d, nil)",
					prevDirty, err, gen)
			}
			if gotState := cache.frameAt(frameIdx).state.Load(); gotState != uint32(pageCacheReady) {
				lease.Release()
				t.Fatalf("frame state after replacement = %d, want pageCacheReady", gotState)
			}
			if !bytes.Equal(lease.Payload()[:4], after) {
				lease.Release()
				t.Fatalf("updated payload = %x, want %x", lease.Payload()[:4], after)
			}
			if cache.frameAt(frameIdx).flags.Load()&pageCacheFrameNeedsReseal == 0 {
				lease.Release()
				t.Fatal("needs-reseal flag not set after in-place replacement")
			}
			// Simulate checkpoint resealing under frame.lock.
			frame := cache.frameAt(frameIdx)
			frame.lock.Lock()
			_, sealErr := sealPage(cache.extentBytes(frameIdx, ref.Length), false)
			if sealErr == nil {
				frame.flags.And(^uint32(pageCacheFrameNeedsReseal))
			}
			frame.lock.Unlock()
			if sealErr != nil {
				lease.Release()
				t.Fatalf("checkpoint reseal after ReplaceLeasedCanonicalDirty: %v", sealErr)
			}
			lease.Release()

			// Post-checkpoint Acquire verifies valid CRC and updated bytes.
			checkLease, err := cache.Acquire(ref)
			if err != nil {
				t.Fatalf("post-reseal Acquire: %v", err)
			}
			if _, opened, openErr := OpenPage(checkLease.Page()); openErr != nil || !bytes.Equal(opened[:4], after) {
				checkLease.Release()
				t.Fatalf("post-reseal OpenPage = (err=%v, bytes=%x), want (nil, %x)", openErr, opened[:4], after)
			}
			checkLease.Release()
		})
	}
}

func TestPageCacheShrinkActiveBudgetEnforcesCeilingAndGrower(t *testing.T) {
	file, storeID, refs := newPageCacheFixture(t, 12)
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:        pageCacheTestPageSize,
		ResidentBytes:   12 * pageCacheTestPageSize,
		StoreID:         storeID,
		ReadConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	// Shrink active budget from 12 pages down to 4 pages without a grower.
	budget, ok := cache.ShrinkActiveBudget(4 * pageCacheTestPageSize)
	if !ok || budget != 4*pageCacheTestPageSize {
		t.Fatalf("ShrinkActiveBudget = (%d, %v), want (%d, true)", budget, ok, 4*pageCacheTestPageSize)
	}
	if got := cache.ActiveBudgetBytes(); got != 4*pageCacheTestPageSize {
		t.Fatalf("ActiveBudgetBytes = %d, want %d", got, 4*pageCacheTestPageSize)
	}

	// Sequential reads across all 12 pages must never exceed the 4-page ceiling.
	for i, ref := range refs {
		l, err := cache.Acquire(ref)
		if err != nil {
			t.Fatalf("Acquire(%d) under shrunk budget: %v", i, err)
		}
		if stats := cache.Stats(); stats.ReservedBytes > uint64(budget) {
			l.Release()
			t.Fatalf("step %d: ReservedBytes %d exceeded shrunk active budget %d",
				i, stats.ReservedBytes, budget)
		}
		l.Release()
	}

	// Pin 4 pages (filling the entire shrunk budget): a 5th miss must return
	// ErrPageCachePinned instead of taking slots outside the shrunk ceiling.
	var leases []PageLease
	for i := range 4 {
		l, err := cache.Acquire(refs[i])
		if err != nil {
			t.Fatalf("pin %d: %v", i, err)
		}
		leases = append(leases, l)
	}
	if _, err := cache.Acquire(refs[4]); !errors.Is(err, ErrPageCachePinned) {
		for _, l := range leases {
			l.Release()
		}
		t.Fatalf("5th pinned Acquire under 4-page ceiling = %v, want %v", err, ErrPageCachePinned)
	}

	// Install a budget grower that grants up to 2 extra pages; now the 5th miss
	// re-acquires quota and succeeds.
	var growCalls atomic.Int32
	cache.SetActiveBudgetGrower(func(minBytes, maxBytes int64, force bool) int64 {
		growCalls.Add(1)
		if force {
			t.Errorf("read miss unexpectedly passed force=true")
		}
		newBudget, active := cache.GrowActiveBudget(cache.ActiveBudgetBytes() + 2*pageCacheTestPageSize)
		if !active {
			return 0
		}
		return newBudget
	})
	fifth, err := cache.Acquire(refs[4])
	if err != nil {
		for _, l := range leases {
			l.Release()
		}
		t.Fatalf("5th Acquire after installing grower: %v", err)
	}
	leases = append(leases, fifth)
	if growCalls.Load() != 1 {
		t.Fatalf("grow calls = %d, want 1", growCalls.Load())
	}
	if got := cache.ActiveBudgetBytes(); got != 6*pageCacheTestPageSize {
		t.Fatalf("ActiveBudgetBytes after grow = %d, want %d", got, 6*pageCacheTestPageSize)
	}
	if stats := cache.Stats(); stats.ReservedBytes != 5*pageCacheTestPageSize {
		t.Fatalf("ReservedBytes after grow = %d, want %d", stats.ReservedBytes, 5*pageCacheTestPageSize)
	}
	for _, l := range leases {
		l.Release()
	}
}
