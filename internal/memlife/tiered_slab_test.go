package memlife

import (
	"errors"
	"sync"
	"testing"
)

func TestTieredSlabValidation(t *testing.T) {
	Reset()
	defer Reset()

	if _, err := NewTieredSlab(NumTags, nil, false); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("invalid tag = %v, want ErrInvalidSize", err)
	}
	if _, err := NewTieredSlab(TagQueryScratch, []SlabTier{{Size: 0, Capacity: 2}}, false); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("zero Size = %v, want ErrInvalidSize", err)
	}
	if _, err := NewTieredSlab(TagQueryScratch, []SlabTier{{Size: 64, Capacity: 0}}, false); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("zero Capacity = %v, want ErrInvalidSize", err)
	}
	// Ensure partial slab creation is rolled back cleanly when a later tier fails.
	if _, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 64, Capacity: 4},
		{Size: -1, Capacity: 2},
	}, false); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("mixed invalid tier = %v, want ErrInvalidSize", err)
	}
	AssertNoLeaks(t, TagQueryScratch)
}

func TestTieredSlabTiersSpillFallbackAndLeakCheck(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	// Intentionally pass unsorted tiers to verify sorting by Size ascending.
	ts, err := NewTieredSlab(TagQueryScratch, []SlabTier{
		{Size: 256, Capacity: 2},
		{Size: 64, Capacity: 2},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	if ts.Tag() != TagQueryScratch || ts.TierCount() != 2 {
		t.Fatalf("metadata tag=%v tiers=%d, want %v/2", ts.Tag(), ts.TierCount(), TagQueryScratch)
	}
	slot0, cap0, _, ok0 := ts.TierStats(0)
	slot1, cap1, _, ok1 := ts.TierStats(1)
	if !ok0 || !ok1 || slot0 != 64 || cap0 != 2 || slot1 != 256 || cap1 != 2 {
		t.Fatalf("unexpected sorted tiers: (%d,%d,%v) (%d,%d,%v)", slot0, cap0, ok0, slot1, cap1, ok1)
	}
	if _, _, _, ok := ts.TierStats(2); ok {
		t.Fatal("TierStats(2) succeeded on 2-tier slab")
	}

	baseline := Snapshot()

	// Zero/negative sizes return empty lease without charging.
	empty := ts.Acquire(0)
	if empty.Bytes() != nil {
		t.Fatal("Acquire(0) returned non-nil Bytes")
	}
	empty.Release()
	empty.Release()

	// Hit tier 0 twice (exact fit and smaller).
	l0 := ts.Acquire(32)
	l1 := ts.Acquire(64)
	if !l0.IsOffHeap() || l0.IsSpill() {
		t.Fatalf("l0 flags IsOffHeap=%v IsSpill=%v, want true/false", l0.IsOffHeap(), l0.IsSpill())
	}
	if len(l0.Bytes()) != 32 || cap(l0.Bytes()) != 32 {
		t.Fatalf("l0 shape len=%d cap=%d, want 32/32", len(l0.Bytes()), cap(l0.Bytes()))
	}
	if len(l1.Bytes()) != 64 || cap(l1.Bytes()) != 64 {
		t.Fatalf("l1 shape len=%d cap=%d, want 64/64", len(l1.Bytes()), cap(l1.Bytes()))
	}
	_, _, live0, _ := ts.TierStats(0)
	if live0 != 2 {
		t.Fatalf("tier 0 live = %d, want 2", live0)
	}

	// Tier 0 is full; AcquireTier(0, ...) refuses to overflow into tier 1 or heap.
	if miss, ok := ts.AcquireTier(0, 32); ok || miss.Bytes() != nil {
		t.Fatalf("AcquireTier(0) succeeded when full: ok=%v", ok)
	}
	if miss, ok := ts.AcquireTier(0, 128); ok || miss.Bytes() != nil {
		t.Fatalf("AcquireTier(0, 128) succeeded past slot size: ok=%v", ok)
	}
	if miss, ok := ts.AcquireTier(9, 32); ok || miss.Bytes() != nil {
		t.Fatalf("AcquireTier(9) succeeded out of range: ok=%v", ok)
	}

	// Tier 0 is full; next small request overflows into tier 1.
	l2 := ts.Acquire(48)
	_, _, live1, _ := ts.TierStats(1)
	if live1 != 1 {
		t.Fatalf("tier 1 live after overflow = %d, want 1", live1)
	}

	// Hit tier 1 with a 128-byte request.
	l3 := ts.Acquire(128)
	_, _, live1, _ = ts.TierStats(1)
	if live1 != 2 {
		t.Fatalf("tier 1 live = %d, want 2", live1)
	}

	// Both tiers are now full; next fitting request falls back to tracked Go heap.
	beforeHeap := LiveBytes(TagQueryScratch)
	lHeap := ts.Acquire(64)
	if lHeap.kind != leaseKindHeap || lHeap.IsOffHeap() || lHeap.IsSpill() || len(lHeap.Bytes()) != 64 {
		t.Fatalf("expected heap fallback, got kind=%d len=%d", lHeap.kind, len(lHeap.Bytes()))
	}
	if LiveBytes(TagQueryScratch) <= beforeHeap {
		t.Fatal("heap fallback did not charge LiveBytes")
	}

	// Oversized request spills to MmapBackend.
	beforeSpill := LiveBytes(TagQueryScratch)
	lSpill := ts.Acquire(8192)
	if lSpill.kind != leaseKindSpill || !lSpill.IsOffHeap() || !lSpill.IsSpill() || len(lSpill.Bytes()) != 8192 || cap(lSpill.Bytes()) != 8192 {
		t.Fatalf("expected spill lease of 8192, got kind=%d len=%d cap=%d", lSpill.kind, len(lSpill.Bytes()), cap(lSpill.Bytes()))
	}
	if LiveBytes(TagQueryScratch) < beforeSpill+8192 {
		t.Fatalf("spill LiveBytes did not grow by >= 8192: before=%d after=%d", beforeSpill, LiveBytes(TagQueryScratch))
	}

	// Write bytes across all active leases and verify isolation.
	for i, l := range []*SlabLease{&l0, &l1, &l2, &l3, &lHeap, &lSpill} {
		b := l.Bytes()
		b[0] = byte(i + 10)
		b[len(b)-1] = byte(i + 20)
	}

	// Double Release is idempotent and does not record DoubleFrees.
	l0.Release()
	l0.Release()
	if l0.Bytes() != nil {
		t.Fatal("Bytes() after Release returned non-nil")
	}
	l1.Release()
	l2.Release()
	l3.Release()
	lHeap.Release()
	lHeap.Release()
	lSpill.Release()
	lSpill.Release()

	AssertDeltaZero(t, baseline, TagQueryScratch)

	// Close is idempotent and releases all underlying slab memory.
	if err := ts.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := ts.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	AssertNoLeaks(t, TagQueryScratch)

	// Post-close Acquire falls back safely to tracked heap and uncharges on Release.
	afterClose := ts.Acquire(100)
	if len(afterClose.Bytes()) != 100 {
		t.Fatalf("post-close Acquire len = %d, want 100", len(afterClose.Bytes()))
	}
	afterClose.Release()
	AssertNoLeaks(t, TagQueryScratch)
}

func TestTieredSlabConcurrentRace(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	ts, err := NewTieredSlab(TagStorageSlab, []SlabTier{
		{Size: 128, Capacity: 8},
		{Size: 1024, Capacity: 4},
	}, true)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer func() {
		if err := ts.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		AssertNoLeaks(t, TagStorageSlab)
	}()

	sizes := []int{64, 128, 512, 1024, 4096}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 200 {
				sz := sizes[(id+i)%len(sizes)]
				lease := ts.Acquire(sz)
				b := lease.Bytes()
				b[0] = byte(id)
				b[len(b)-1] = byte(i)
				lease.Release()
				lease.Release()
			}
		}(g)
	}
	wg.Wait()
}

func TestTieredSlabSteadyStateZeroAllocs(t *testing.T) {
	ts, err := NewTieredSlab(TagScratchLease, []SlabTier{
		{Size: 256, Capacity: 16},
		{Size: 4096, Capacity: 4},
	}, false)
	if err != nil {
		t.Fatalf("NewTieredSlab: %v", err)
	}
	defer ts.Close()

	allocs := testing.AllocsPerRun(1000, func() {
		l := ts.Acquire(192)
		b := l.Bytes()
		b[0] = 42
		l.Release()
	})
	if allocs != 0 {
		t.Fatalf("TieredSlab steady-state Acquire/Release allocs = %v, want 0", allocs)
	}
	tierAllocs := testing.AllocsPerRun(1000, func() {
		l, ok := ts.AcquireTier(0, 192)
		if !ok {
			t.Fatal("AcquireTier(0) failed")
		}
		l.Bytes()[0] = 7
		l.Release()
	})
	if tierAllocs != 0 {
		t.Fatalf("TieredSlab steady-state AcquireTier/Release allocs = %v, want 0", tierAllocs)
	}
}
