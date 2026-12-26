package storeio

import "testing"

func TestPageCacheDemandDirectory(t *testing.T) {
	const slots = frameBlockSize*3 + 1
	file, id, refs := newPageCacheFixture(t, slots+1)
	c, err := NewPageCache(file, PageCacheOptions{PageSize: pageCacheTestPageSize, MaxPageSize: pageCacheTestPageSize, ResidentBytes: slots * pageCacheTestPageSize, StoreID: id, Backend: BackendPortable})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Stats().Frames != slots || len(c.firstFrames) != frameBlockSize {
		t.Fatal("incorrect capacity")
	}
	if c.tryPinFrameReady(slots-1, pageCacheKey{}, &PageLease{}) {
		t.Fatal("hint admitted unused frame")
	}
	for i := range c.frameBlocks {
		if c.frameBlocks[i].Load() != nil {
			t.Fatal("allocated unused block")
		}
	}
	var hint pageCacheFrameHint
	for i, ref := range refs {
		lease, err := c.acquireFrameHinted(ref, &hint)
		if err != nil || lease.Payload()[0] != byte(i+1) {
			t.Fatalf("page %d: %v", i, err)
		}
		lease.Release()
	}
	if stats := c.Stats(); stats.PageReads != slots+1 || stats.Evictions != 1 {
		t.Fatalf("stats %+v", stats)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.acquireFrameHinted(refs[slots], &hint); err == nil {
		t.Fatal("accepted after close")
	}
}

func BenchmarkPageCacheWarmLateBlock(b *testing.B) {
	file, id, refs := newPageCacheFixture(b, frameBlockSize+1)
	c, err := NewPageCache(file, PageCacheOptions{PageSize: pageCacheTestPageSize, MaxPageSize: pageCacheTestPageSize, ResidentBytes: 64 << 20, StoreID: id, Backend: BackendPortable})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	for _, ref := range refs {
		l, err := c.Acquire(ref)
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
	ref := refs[len(refs)-1]
	b.ReportAllocs()
	for b.Loop() {
		l, err := c.Acquire(ref)
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
}

// A one-slot partial zone at the end of the cache gets selected first.
// Walking the resulting high-water mark must not materialize the gap.
func TestPageCacheSparseDirectoryScan(t *testing.T) {
	const slots = frameBlockSize*8 + 1
	file, id, refs := newPageCacheFixture(t, 1)
	c, err := NewPageCache(file, PageCacheOptions{PageSize: pageCacheTestPageSize, MaxPageSize: 16 * pageCacheTestPageSize, ResidentBytes: slots * pageCacheTestPageSize, StoreID: id, Backend: BackendPortable})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	l, err := c.Acquire(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	if l.frame != slots-1 && c.frameHigh != slots {
		t.Fatal("fixture did not exercise sparse tail")
	}
	if stats := c.Stats(); stats.ReadyFrames != 1 {
		t.Fatal(stats)
	}
	c.mu.Lock()
	c.rebuildTableLocked()
	c.reclaimCleanLocked(slots * pageCacheTestPageSize)
	c.mu.Unlock()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	for i := range len(c.frameBlocks) - 1 {
		if c.frameBlocks[i].Load() != nil {
			t.Fatalf("allocated block %d during scan", i)
		}
	}
	if got := c.blocks.allocatedBlocks(); got != 1 {
		t.Fatalf("allocated %d run-allocator blocks, want 1 (tail only)", got)
	}
}
