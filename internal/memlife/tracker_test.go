package memlife

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
)

func TestTrackerCountersAndZeroAllocsFastPath(t *testing.T) {
	Reset()
	defer Reset()

	if DebugTrackingEnabled() {
		t.Fatal("debug tracking must be off by default")
	}

	id := RecordAlloc(TagStoreMem, 4096)
	if id != 0 {
		t.Fatalf("expected handle id 0 with debug off, got %d", id)
	}
	if got := LiveBytes(TagStoreMem); got != 4096 {
		t.Fatalf("LiveBytes = %d, want 4096", got)
	}
	if got := LiveAllocs(TagStoreMem); got != 1 {
		t.Fatalf("LiveAllocs = %d, want 1", got)
	}
	id2 := RecordAlloc(TagStoreMem, 8192)
	if id2 != 0 {
		t.Fatalf("expected handle id 0, got %d", id2)
	}
	ts := TagSnapshot(TagStoreMem)
	if ts.LiveBytes != 12288 || ts.PeakBytes != 12288 || ts.TotalAllocs != 2 || ts.TotalFrees != 0 {
		t.Fatalf("unexpected tag snapshot: %+v", ts)
	}
	RecordFree(TagStoreMem, id, 4096)
	RecordFree(TagStoreMem, id2, 8192)
	ts = TagSnapshot(TagStoreMem)
	if ts.LiveBytes != 0 || ts.LiveAllocs != 0 || ts.PeakBytes != 12288 || ts.TotalFrees != 2 {
		t.Fatalf("unexpected tag snapshot after free: %+v", ts)
	}
	AssertNoLeaks(t, TagStoreMem)

	// Fast path must perform zero heap allocations when debug tracking is off.
	allocs := testing.AllocsPerRun(1000, func() {
		h := RecordAlloc(TagStoreIOArena, 4096)
		_ = LiveBytes(TagStoreIOArena)
		RecordFree(TagStoreIOArena, h, 4096)
	})
	if allocs != 0 {
		t.Fatalf("fast-path RecordAlloc/LiveBytes/RecordFree allocs = %v, want 0", allocs)
	}
}

func TestDebugTrackingCatchesLeaksAndDoubleFree(t *testing.T) {
	Reset()
	defer Reset()

	disable := EnableDebugTracking()
	defer disable()

	before := Snapshot()
	leakedID := allocHelperForTest(TagExprJIT, 8192)
	if leakedID == 0 {
		t.Fatal("expected non-zero debug handle id")
	}

	leaks := Leaks(before.Epoch, TagExprJIT)
	if len(leaks) != 1 {
		t.Fatalf("len(Leaks) = %d, want 1", len(leaks))
	}
	if leaks[0].Size != 8192 || leaks[0].Tag != TagExprJIT {
		t.Fatalf("unexpected leak record: %+v", leaks[0])
	}
	if !strings.Contains(leaks[0].Stack, "allocHelperForTest") {
		t.Fatalf("expected stack to contain allocHelperForTest, got:\n%s", leaks[0].Stack)
	}

	// Free once cleanly, then trigger double-free.
	RecordFree(TagExprJIT, leakedID, 8192)
	if got := LiveBytes(TagExprJIT); got != 0 {
		t.Fatalf("LiveBytes after free = %d, want 0", got)
	}
	RecordFree(TagExprJIT, leakedID, 8192)
	ts := TagSnapshot(TagExprJIT)
	if ts.DoubleFrees != 1 {
		t.Fatalf("DoubleFrees = %d, want 1", ts.DoubleFrees)
	}
	if ts.LiveBytes != 0 || ts.LiveAllocs != 0 {
		t.Fatalf("double-free corrupted live counters: %+v", ts)
	}
}

func allocHelperForTest(tag Tag, size uint64) uint64 {
	return RecordAlloc(tag, size)
}

func TestHeapBackendContract(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	CheckBackendContract(t, NewHeapBackend())
}

// CheckBackendContract validates any Backend implementation against the strict
// ownership, pinning, idempotent Close, strict Release, double-free, and
// use-after-close contract.
func CheckBackendContract(t *testing.T, b Backend) {
	t.Helper()
	before := Snapshot()

	r, err := b.Alloc(4096, TagStoreMem)
	if err != nil {
		t.Fatalf("%s.Alloc: %v", b.Name(), err)
	}
	buf, err := r.Bytes()
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if len(buf) != 4096 {
		t.Fatalf("len(Bytes) = %d, want 4096", len(buf))
	}
	buf[0] = 0xAB

	if err := r.Pin(); err != nil {
		t.Fatalf("Pin: %v", err)
	}
	if err := r.Close(); !errors.Is(err, ErrPinned) {
		t.Fatalf("Close while pinned = %v, want ErrPinned", err)
	}
	if err := r.Release(); !errors.Is(err, ErrPinned) {
		t.Fatalf("Release while pinned = %v, want ErrPinned", err)
	}
	if err := r.Unpin(); err != nil {
		t.Fatalf("Unpin: %v", err)
	}
	if err := r.Unpin(); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("extra Unpin = %v, want ErrDoubleFree", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent Close succeeds.
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	// Strict Release after Close reports double-free.
	if err := r.Release(); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("Release after Close = %v, want ErrDoubleFree", err)
	}
	// Use after close is rejected.
	if _, err := r.Bytes(); !errors.Is(err, ErrUseAfterClose) {
		t.Fatalf("Bytes after Close = %v, want ErrUseAfterClose", err)
	}
	if err := r.Pin(); !errors.Is(err, ErrUseAfterClose) {
		t.Fatalf("Pin after Close = %v, want ErrUseAfterClose", err)
	}

	// Arena lifecycle.
	a, err := b.NewArena(TagStoreIOArena, 1024)
	if err != nil {
		t.Fatalf("%s.NewArena: %v", b.Name(), err)
	}
	r1, err := a.Alloc(100)
	if err != nil {
		t.Fatalf("Arena.Alloc(100): %v", err)
	}
	if err := a.Reset(); !errors.Is(err, ErrPinned) {
		t.Fatalf("Arena.Reset with live region = %v, want ErrPinned", err)
	}
	if err := a.Close(); !errors.Is(err, ErrPinned) {
		t.Fatalf("Arena.Close with live region = %v, want ErrPinned", err)
	}
	if err := r1.Release(); err != nil {
		t.Fatalf("r1.Release: %v", err)
	}
	if err := a.Reset(); err != nil {
		t.Fatalf("Arena.Reset: %v", err)
	}
	if a.Used() != 0 {
		t.Fatalf("Arena.Used after Reset = %d, want 0", a.Used())
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Arena.Close: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("second Arena.Close: %v", err)
	}
	if _, err := a.Alloc(8); !errors.Is(err, ErrUseAfterClose) {
		t.Fatalf("Arena.Alloc after Close = %v, want ErrUseAfterClose", err)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("%s.Close: %v", b.Name(), err)
	}
	if _, err := b.Alloc(8, TagStoreMem); !errors.Is(err, ErrBackendClosed) {
		t.Fatalf("Alloc after backend Close = %v, want ErrBackendClosed", err)
	}

	after := Snapshot()
	if after.Tags[TagStoreMem].LiveBytes != before.Tags[TagStoreMem].LiveBytes {
		t.Fatalf("TagStoreMem leaked bytes: before=%d after=%d",
			before.Tags[TagStoreMem].LiveBytes, after.Tags[TagStoreMem].LiveBytes)
	}
	if after.Tags[TagStoreIOArena].LiveBytes != before.Tags[TagStoreIOArena].LiveBytes {
		t.Fatalf("TagStoreIOArena leaked bytes: before=%d after=%d",
			before.Tags[TagStoreIOArena].LiveBytes, after.Tags[TagStoreIOArena].LiveBytes)
	}
	if after.Tags[TagStoreMem].DoubleFrees != before.Tags[TagStoreMem].DoubleFrees+2 {
		t.Fatalf("expected 2 double-free detections, got %d",
			after.Tags[TagStoreMem].DoubleFrees-before.Tags[TagStoreMem].DoubleFrees)
	}
	if after.Tags[TagStoreMem].UseAfterClose != before.Tags[TagStoreMem].UseAfterClose+2 {
		t.Fatalf("expected 2 use-after-close detections, got %d",
			after.Tags[TagStoreMem].UseAfterClose-before.Tags[TagStoreMem].UseAfterClose)
	}
}

func TestRegionConcurrentLifecycle(t *testing.T) {
	Reset()
	defer Reset()
	b := NewHeapBackend()
	defer b.Close()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				r, err := b.Alloc(256, TagScratchLease)
				if err != nil {
					t.Errorf("Alloc: %v", err)
					return
				}
				if err := r.Pin(); err != nil {
					t.Errorf("Pin: %v", err)
				}
				if err := r.Unpin(); err != nil {
					t.Errorf("Unpin: %v", err)
				}
				if err := r.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	AssertNoLeaks(t, TagScratchLease)
}

func TestRegionReleaseErrorKeepsCharge(t *testing.T) {
	Reset()
	defer Reset()
	boom := errors.New("munmap failed")
	attempts := 0
	r := NewRegion(TagVGraph, make([]byte, 1024), func([]byte) error {
		attempts++
		if attempts == 1 {
			return boom
		}
		return nil
	})
	if err := r.Close(); !errors.Is(err, boom) {
		t.Fatalf("first Close = %v, want boom", err)
	}
	if got := LiveBytes(TagVGraph); got != 1024 {
		t.Fatalf("LiveBytes after failed release = %d, want 1024", got)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("retry Close = %v, want nil", err)
	}
	AssertNoLeaks(t, TagVGraph)
}

func TestAssertDeltaZeroAndLeakReporting(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	// Pre-existing allocation before snapshot.
	preID := RecordAlloc(TagSpill, 1024)
	defer RecordFree(TagSpill, preID, 1024)

	snap := Snapshot()
	id := RecordAlloc(TagSpill, 2048)
	RecordFree(TagSpill, id, 2048)
	AssertDeltaZero(t, snap, TagSpill)

	// Verify violation reporting formats tag stats and leak stacks cleanly.
	var fake fakeTB
	leakID := RecordAlloc(TagSpill, 512)
	defer RecordFree(TagSpill, leakID, 512)
	AssertNoLeaks(&fake, TagSpill)
	if !strings.Contains(fake.msg, "lifecycle violations detected") || !strings.Contains(fake.msg, "tag=spill") || !strings.Contains(fake.msg, "liveBytes=1536") {
		t.Fatalf("unexpected AssertNoLeaks message: %s", fake.msg)
	}
	fake.msg = ""
	AssertDeltaZero(&fake, snap, TagSpill)
	if !strings.Contains(fake.msg, "lifecycle delta violations detected") || !strings.Contains(fake.msg, "liveBytes=1024->1536") {
		t.Fatalf("unexpected AssertDeltaZero message: %s", fake.msg)
	}
}

type fakeTB struct{ msg string }

func (f *fakeTB) Helper() {}
func (f *fakeTB) Fatalf(format string, args ...any) {
	f.msg = fmt.Sprintf(format, args...)
}

func TestHeapArenaAllocOverflowAndBoundaries(t *testing.T) {
	Reset()
	defer Reset()
	b := NewHeapBackend()
	defer b.Close()

	a, err := b.NewArena(TagStoreIOArena, 64)
	if err != nil {
		t.Fatalf("NewArena: %v", err)
	}
	defer a.Close()

	r0, err := a.Alloc(8)
	if err != nil {
		t.Fatalf("Alloc(8): %v", err)
	}
	defer r0.Close()

	// Size near MaxInt must not wrap a.used + aligned negative and panic.
	if _, err := a.Alloc(math.MaxInt - 7); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("Alloc(MaxInt-7) = %v, want ErrInvalidSize", err)
	}
	if _, err := a.Alloc(math.MaxInt); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("Alloc(MaxInt) = %v, want ErrInvalidSize", err)
	}
	if _, err := a.Alloc(-1); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("Alloc(-1) = %v, want ErrInvalidSize", err)
	}
	if _, err := b.Alloc(8, NumTags); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("Alloc(invalid tag) = %v, want ErrInvalidSize", err)
	}
	if _, err := b.NewArena(NumTags, 64); !errors.Is(err, ErrInvalidSize) {
		t.Fatalf("NewArena(invalid tag) = %v, want ErrInvalidSize", err)
	}
}

func TestHeapArenaSubRegionDoesNotDoubleFree(t *testing.T) {
	Reset()
	defer Reset()
	b := NewHeapBackend()
	defer b.Close()

	a, err := b.NewArena(TagStoreIOArena, 1024)
	if err != nil {
		t.Fatalf("NewArena: %v", err)
	}
	r, err := a.Alloc(100)
	if err != nil {
		t.Fatalf("Alloc(100): %v", err)
	}
	if err := r.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	ts := TagSnapshot(TagStoreIOArena)
	if ts.LiveBytes != 1024 || ts.LiveAllocs != 1 || ts.TotalFrees != 0 {
		t.Fatalf("sub-region Release corrupted parent arena counters: %+v", ts)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Arena.Close: %v", err)
	}
	AssertNoLeaks(t, TagStoreIOArena)
}
