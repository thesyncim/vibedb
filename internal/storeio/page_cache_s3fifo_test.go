package storeio

import (
	"sync"
	"testing"
)

func TestPageCacheTableStartsSmallAndGrows(t *testing.T) {
	file, id, refs := newPageCacheFixture(t, 600)
	// 64 MiB budget (16,384 slots) previously allocated 32,768 table slots (128 KiB) eagerly.
	c, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		MaxPageSize:   64 << 10,
		ResidentBytes: 64 << 20,
		StoreID:       id,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	c.mu.Lock()
	initTableLen := len(c.table)
	fullTableLen := c.fullTableSize
	c.mu.Unlock()
	if initTableLen != pageCacheInitialTableSize {
		t.Fatalf("initial table len = %d, want %d", initTableLen, pageCacheInitialTableSize)
	}
	if fullTableLen <= initTableLen {
		t.Fatalf("fullTableSize = %d <= init %d", fullTableLen, initTableLen)
	}

	// Acquire a few pages (< eviction): main/ghost S3-FIFO structures stay nil (0 B).
	for _, ref := range refs[:16] {
		l, err := c.Acquire(ref)
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	c.mu.Lock()
	if c.s3.main.buf != nil || c.s3.ghostKeys != nil {
		c.mu.Unlock()
		t.Fatal("expected lazy nil main/ghost structures before any eviction")
	}
	c.mu.Unlock()

	// Acquire 600 distinct pages -> forces table growth past initial 512 slots.
	for i, ref := range refs {
		l, err := c.Acquire(ref)
		if err != nil || l.Payload()[0] != byte(i+1) {
			t.Fatalf("acquire %d: err=%v", i, err)
		}
		l.Release()
	}
	c.mu.Lock()
	grownLen := len(c.table)
	live := c.tableLive
	viewLen := len(c.tableView.Load().slots)
	c.mu.Unlock()
	if grownLen <= initTableLen || grownLen > fullTableLen {
		t.Fatalf("grown table len = %d, want (%d, %d]", grownLen, initTableLen, fullTableLen)
	}
	if viewLen != grownLen {
		t.Fatalf("tableView len = %d != table len %d", viewLen, grownLen)
	}
	if live != len(refs) {
		t.Fatalf("tableLive = %d, want %d", live, len(refs))
	}

	// All 600 pages must remain hot hits with zero extra disk reads.
	readsBefore := c.Stats().PageReads
	for i, ref := range refs {
		l, err := c.Acquire(ref)
		if err != nil || l.Payload()[0] != byte(i+1) {
			t.Fatalf("warm acquire %d: err=%v", i, err)
		}
		l.Release()
	}
	if got := c.Stats().PageReads; got != readsBefore {
		t.Fatalf("unexpected reads after table growth: %d -> %d", readsBefore, got)
	}
}

func TestPageCacheS3FIFOScanResistanceVsClock(t *testing.T) {
	const (
		cacheSlots = 64
		hotCount   = 40
		scanCount  = 400
		totalPages = hotCount + scanCount
		rounds     = 6
	)
	file, id, refs := newPageCacheFixture(t, totalPages)
	c, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		MaxPageSize:   pageCacheTestPageSize,
		ResidentBytes: cacheSlots * pageCacheTestPageSize,
		StoreID:       id,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Build exact workload trace: warm hot set twice (promotes to Main),
	// then alternate sequential cold scans with hot OLTP bursts.
	trace := make([]int, 0, hotCount*2+rounds*(scanCount/rounds+hotCount*2))
	for range 2 {
		for i := range hotCount {
			trace = append(trace, i)
		}
	}
	scanIdx := hotCount
	for range rounds {
		for range scanCount / rounds {
			trace = append(trace, scanIdx)
			scanIdx++
		}
		for i := range hotCount {
			trace = append(trace, i)
		}
	}

	// Run one final sequential scan burst right before checking hot-set retention.
	for i := range cacheSlots {
		p := hotCount + i
		trace = append(trace, p)
	}

	// Run live PageCache (S3-FIFO).
	for _, p := range trace {
		l, err := c.Acquire(refs[p])
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	st := c.Stats()
	c.mu.Lock()
	promos, smallEv, mainEv, ghostHits := c.s3.promotions, c.s3.smallEvicts, c.s3.mainEvicts, c.s3.ghostHits
	c.mu.Unlock()

	// Measure hot-set misses after initial warm-up in a second hot pass.
	readsBeforeHot := c.Stats().PageReads
	for i := range hotCount {
		l, err := c.Acquire(refs[i])
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	s3HotMisses := c.Stats().PageReads - readsBeforeHot
	s3TotalMiss := float64(st.PageReads) / float64(len(trace))

	// Run 1-bit CLOCK reference on the exact same trace (pin=true sets ref=true).
	clockMisses, clockHotMisses := simClock1Bit(cacheSlots, trace, hotCount)
	clockTotalMiss := float64(clockMisses) / float64(len(trace))

	t.Logf("Scan-polluted trace (cap=%d, hot=%d, scan=%d): S3-FIFO miss=%.4f (hotMiss=%d/%d) vs CLOCK miss=%.4f (hotMiss=%d/%d) [promos=%d smallEv=%d mainEv=%d ghostHits=%d]",
		cacheSlots, hotCount, scanCount, s3TotalMiss, s3HotMisses, hotCount, clockTotalMiss, clockHotMisses, hotCount,
		promos, smallEv, mainEv, ghostHits)

	if promos == 0 || smallEv == 0 {
		t.Fatalf("expected active S3-FIFO promotion and small eviction, got promos=%d smallEv=%d", promos, smallEv)
	}
	if s3TotalMiss >= clockTotalMiss {
		t.Fatalf("expected S3-FIFO total miss ratio %.4f < CLOCK %.4f", s3TotalMiss, clockTotalMiss)
	}
	if s3HotMisses >= uint64(clockHotMisses) {
		t.Fatalf("expected S3-FIFO hot-set misses %d < CLOCK %d", s3HotMisses, clockHotMisses)
	}
}

func simClock1Bit(capacity int, trace []int, hotCount int) (totalMisses, hotMissesAfter int) {
	keys := make([]int, capacity)
	ref := make([]bool, capacity)
	used := make([]bool, capacity)
	present := make(map[int]int, capacity)
	hand := 0
	access := func(p int) bool {
		if idx, ok := present[p]; ok {
			ref[idx] = true
			return true
		}
		for {
			if !used[hand] {
				break
			}
			if ref[hand] {
				ref[hand] = false
				hand = (hand + 1) % capacity
				continue
			}
			delete(present, keys[hand])
			break
		}
		keys[hand] = p
		ref[hand] = true // matches PageCache pin=true admission
		used[hand] = true
		present[p] = hand
		hand = (hand + 1) % capacity
		return false
	}
	for _, p := range trace {
		if !access(p) {
			totalMisses++
		}
	}
	for i := range hotCount {
		if !access(i) {
			hotMissesAfter++
		}
	}
	return totalMisses, hotMissesAfter
}

func TestPageCacheS3FIFOGhostAdmission(t *testing.T) {
	const cacheSlots = 16
	file, id, refs := newPageCacheFixture(t, 40)
	c, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		MaxPageSize:   pageCacheTestPageSize,
		ResidentBytes: cacheSlots * pageCacheTestPageSize,
		StoreID:       id,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Fill cache + push refs[0] out of Small into Ghost with 1-hit accesses.
	for i := range cacheSlots + 4 {
		l, err := c.Acquire(refs[i])
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	c.mu.Lock()
	ghostBefore := c.s3.ghostHits
	c.mu.Unlock()

	// Re-acquire refs[0] -> must hit Ghost and be admitted directly into Main.
	l, err := c.Acquire(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	idx := l.frame
	l.Release()

	c.mu.Lock()
	ghostAfter := c.s3.ghostHits
	inMain := c.frameAt(idx).flags.Load()&pageCacheFrameInMain != 0
	c.mu.Unlock()
	if ghostAfter <= ghostBefore {
		t.Fatalf("expected ghost hit on re-read of evicted page: %d -> %d", ghostBefore, ghostAfter)
	}
	if !inMain {
		t.Fatal("ghost-admitted page was not placed directly in Main queue")
	}
}

func TestPageCacheDynamicTableAndS3FIFORace(t *testing.T) {
	const (
		cacheSlots = 128
		numPages   = 1024
	)
	file, id, refs := newPageCacheFixture(t, numPages)
	c, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		MaxPageSize:   pageCacheTestPageSize,
		ResidentBytes: cacheSlots * pageCacheTestPageSize,
		StoreID:       id,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			var hint pageCacheFrameHint
			for i := range 800 {
				var p int
				if i%4 == 0 {
					p = (gid*7 + i) % 32 // hot working set
				} else {
					p = (gid*97 + i) % numPages // scan churn
				}
				l, err := c.acquireFrameHinted(refs[p], &hint)
				if err != nil {
					t.Errorf("Acquire(%d): %v", p, err)
					return
				}
				if l.Payload()[0] != byte(p+1) {
					l.Release()
					t.Errorf("payload mismatch page %d", p)
					return
				}
				l.Release()
			}
		}(g)
	}
	wg.Wait()
}

func TestPageCacheS3FIFOWarmZeroAlloc(t *testing.T) {
	file, id, refs := newPageCacheFixture(t, 8)
	c, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		MaxPageSize:   pageCacheTestPageSize,
		ResidentBytes: 8 * pageCacheTestPageSize,
		StoreID:       id,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	for _, ref := range refs {
		for range 4 {
			l, err := c.Acquire(ref)
			if err != nil {
				t.Fatal(err)
			}
			l.Release()
		}
	}
	ref := refs[0]
	unhinted := testing.AllocsPerRun(500, func() {
		l, err := c.Acquire(ref)
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	})
	if unhinted != 0 {
		t.Fatalf("warm Acquire allocs/run = %.2f, want 0", unhinted)
	}
	var hint pageCacheFrameHint
	hinted := testing.AllocsPerRun(500, func() {
		l, err := c.acquireFrameHinted(ref, &hint)
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	})
	if hinted != 0 {
		t.Fatalf("warm acquireFrameHinted allocs/run = %.2f, want 0", hinted)
	}
}

func BenchmarkPageCacheS3FIFOWarmHit(b *testing.B) {
	file, id, refs := newPageCacheFixture(b, 64)
	c, err := NewPageCache(file, PageCacheOptions{
		PageSize:      pageCacheTestPageSize,
		MaxPageSize:   pageCacheTestPageSize,
		ResidentBytes: 64 * pageCacheTestPageSize,
		StoreID:       id,
		Backend:       BackendPortable,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	for _, ref := range refs {
		for range 4 {
			l, err := c.Acquire(ref)
			if err != nil {
				b.Fatal(err)
			}
			l.Release()
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		l, err := c.Acquire(refs[i&63])
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
}
