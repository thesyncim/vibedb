package memlife

import (
	"errors"
	"math"
	"os"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/bufpoison"
)

func TestMmapBackendContract(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	b := NewMmapBackend()
	wantName := "mmap-fallback"
	if mmapOutsideHeap {
		wantName = "mmap"
	}
	if got := b.Name(); got != wantName {
		t.Fatalf("Name() = %q, want %q", got, wantName)
	}
	CheckBackendContract(t, b)
}

func TestMmapBackendLiveBytesExactness(t *testing.T) {
	Reset()
	defer Reset()

	b := NewMmapBackend()
	defer b.Close()

	r, err := b.Alloc(100, TagStoreMem)
	if err != nil {
		t.Fatalf("Alloc(100): %v", err)
	}
	buf, err := r.Bytes()
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if len(buf) != 100 {
		t.Fatalf("len(buf) = %d, want 100", len(buf))
	}
	live := LiveBytes(TagStoreMem)
	if mmapOutsideHeap {
		page := uint64(os.Getpagesize())
		if live < 100 || live%page != 0 {
			t.Fatalf("LiveBytes = %d, want page-aligned >= 100 (page=%d)", live, page)
		}
	} else if live != 100 {
		t.Fatalf("LiveBytes = %d, want 100", live)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := LiveBytes(TagStoreMem); got != 0 {
		t.Fatalf("LiveBytes after Close = %d, want 0", got)
	}

	a, err := b.NewArena(TagStoreIOArena, 1000)
	if err != nil {
		t.Fatalf("NewArena(1000): %v", err)
	}
	if a.Cap() != 1000 {
		t.Fatalf("Arena.Cap = %d, want 1000", a.Cap())
	}
	if got := LiveBytes(TagStoreIOArena); got < 1000 {
		t.Fatalf("Arena LiveBytes = %d, want >= 1000", got)
	}
	sub, err := a.Alloc(128)
	if err != nil {
		t.Fatalf("Arena.Alloc(128): %v", err)
	}
	if err := a.Close(); !errors.Is(err, ErrPinned) {
		t.Fatalf("Arena.Close while sub-region live = %v, want ErrPinned", err)
	}
	if err := sub.Close(); err != nil {
		t.Fatalf("sub.Close: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Arena.Close: %v", err)
	}
	AssertNoLeaks(t, TagStoreMem, TagStoreIOArena)
}

func TestOffHeapSlabValidation(t *testing.T) {
	Reset()
	defer Reset()

	cases := []struct {
		name     string
		tag      Tag
		slotSize int
		capacity int
	}{
		{name: "invalid tag", tag: NumTags, slotSize: 64, capacity: 4},
		{name: "zero slotSize", tag: TagScratchLease, slotSize: 0, capacity: 4},
		{name: "negative slotSize", tag: TagScratchLease, slotSize: -8, capacity: 4},
		{name: "zero capacity", tag: TagScratchLease, slotSize: 64, capacity: 0},
		{name: "slotSize align overflow", tag: TagScratchLease, slotSize: math.MaxInt, capacity: 1},
		{name: "total size overflow", tag: TagScratchLease, slotSize: math.MaxInt / 2, capacity: 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewOffHeapSlab(tc.tag, tc.slotSize, tc.capacity, false); !errors.Is(err, ErrInvalidSize) {
				t.Fatalf("NewOffHeapSlab = %v, want ErrInvalidSize", err)
			}
		})
	}
	AssertNoLeaks(t, TagScratchLease)
}

func TestOffHeapSlabSingleOwnerLifecycle(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	s, err := NewOffHeapSlab(TagScratchLease, 13, 4, false)
	if err != nil {
		t.Fatalf("NewOffHeapSlab: %v", err)
	}
	if got := s.SlotSize(); got != 16 {
		t.Fatalf("SlotSize() = %d, want 16", got)
	}
	if got := s.Capacity(); got != 4 {
		t.Fatalf("Capacity() = %d, want 4", got)
	}
	if got := LiveBytes(TagScratchLease); got != uint64(s.CapBytes()) || got == 0 {
		t.Fatalf("LiveBytes = %d, CapBytes = %d", got, s.CapBytes())
	}

	// Zero handle is always invalid.
	if _, ok := s.Bytes(0); ok {
		t.Fatal("Bytes(0) succeeded, want false")
	}
	if err := s.Free(0); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("Free(0) = %v, want ErrDoubleFree", err)
	}

	handles := make([]SlabHandle, 4)
	for i := range handles {
		h, buf, ok := s.Alloc()
		if !ok {
			t.Fatalf("Alloc %d failed", i)
		}
		if h == 0 {
			t.Fatalf("Alloc %d returned zero handle", i)
		}
		if len(buf) != 16 || cap(buf) != 16 {
			t.Fatalf("slot %d shape len=%d cap=%d, want 16/16", i, len(buf), cap(buf))
		}
		buf[0] = byte(i + 1)
		handles[i] = h
	}
	if s.LiveSlots() != 4 {
		t.Fatalf("LiveSlots = %d, want 4", s.LiveSlots())
	}
	if _, _, ok := s.Alloc(); ok {
		t.Fatal("Alloc on full slab succeeded, want false")
	}

	// Free slot 3, verify poison (when enabled), stale handle rejection, and gen bump.
	stale := handles[3]
	staleView, ok := s.Bytes(stale)
	if !ok {
		t.Fatal("Bytes(stale) failed before Free")
	}
	if err := s.Free(stale); err != nil {
		t.Fatalf("Free: %v", err)
	}
	if bufpoison.Enabled {
		for i, b := range staleView {
			if b != bufpoison.Pattern {
				t.Fatalf("poisoned byte %d = 0x%02x, want 0x%02x", i, b, bufpoison.Pattern)
			}
		}
	}
	if _, ok := s.Bytes(stale); ok {
		t.Fatal("Bytes(stale) succeeded after Free")
	}
	if err := s.Free(stale); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("double Free = %v, want ErrDoubleFree", err)
	}
	if s.LiveSlots() != 3 {
		t.Fatalf("LiveSlots = %d, want 3", s.LiveSlots())
	}

	// Reallocate gets same slot with new generation; stale handle stays invalid.
	reused, _, ok := s.Alloc()
	if !ok {
		t.Fatal("realloc failed")
	}
	if reused == stale {
		t.Fatalf("reused handle %#x equals stale handle", reused)
	}
	if uint32(reused) != uint32(stale) {
		t.Fatalf("expected LIFO slot reuse: got idx %d, want %d", uint32(reused), uint32(stale))
	}
	if _, ok := s.Bytes(stale); ok {
		t.Fatal("Bytes(stale) succeeded after slot reuse")
	}
	if err := s.Free(stale); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("Free(stale) after reuse = %v, want ErrDoubleFree", err)
	}

	// Verify generation wrap skips 0 so handle never becomes invalid 0.
	idx := uint32(reused)
	s.gens[idx] = math.MaxUint32
	wrapHandle := makeSlabHandle(idx, math.MaxUint32)
	if err := s.Free(wrapHandle); err != nil {
		t.Fatalf("Free(wrapHandle): %v", err)
	}
	if s.gens[idx] != 1 {
		t.Fatalf("wrapped gen = %d, want 1", s.gens[idx])
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if s.LiveSlots() != 0 || s.CapBytes() != 0 {
		t.Fatalf("post-Close state live=%d cap=%d, want 0/0", s.LiveSlots(), s.CapBytes())
	}
	if _, _, ok := s.Alloc(); ok {
		t.Fatal("Alloc after Close succeeded")
	}
	if _, ok := s.Bytes(handles[0]); ok {
		t.Fatal("Bytes after Close succeeded")
	}
	if err := s.Free(handles[0]); !errors.Is(err, ErrClosed) {
		t.Fatalf("Free after Close = %v, want ErrClosed", err)
	}
	ts := TagSnapshot(TagScratchLease)
	if ts.LiveBytes != 0 || ts.LiveAllocs != 0 {
		t.Fatalf("slab leaked bytes/allocs: %+v", ts)
	}
	if ts.DoubleFrees != 3 {
		t.Fatalf("DoubleFrees = %d, want 3", ts.DoubleFrees)
	}
	if leaks := Leaks(0, TagScratchLease); len(leaks) != 0 {
		t.Fatalf("unexpected debug leaks: %+v", leaks)
	}
}

func TestOffHeapSlabThreadSafeRace(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	s, err := NewOffHeapSlab(TagByteMap, 64, 256, true)
	if err != nil {
		t.Fatalf("NewOffHeapSlab: %v", err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		AssertNoLeaks(t, TagByteMap)
	}()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id byte) {
			defer wg.Done()
			for i := range 200 {
				h, buf, ok := s.Alloc()
				if !ok {
					t.Errorf("Alloc failed at g=%d i=%d", id, i)
					return
				}
				buf[0] = id
				buf[len(buf)-1] = byte(i)
				view, ok := s.Bytes(h)
				if !ok || view[0] != id || view[len(view)-1] != byte(i) {
					t.Errorf("Bytes mismatch at g=%d i=%d", id, i)
					return
				}
				if err := s.Free(h); err != nil {
					t.Errorf("Free failed at g=%d i=%d: %v", id, i, err)
					return
				}
			}
		}(byte(g + 1))
	}
	wg.Wait()
	if s.LiveSlots() != 0 {
		t.Fatalf("LiveSlots = %d, want 0", s.LiveSlots())
	}
}

func TestOffHeapSlabAllocFreeZeroAllocs(t *testing.T) {
	s, err := NewOffHeapSlab(TagScratchLease, 128, 64, false)
	if err != nil {
		t.Fatalf("NewOffHeapSlab: %v", err)
	}
	defer s.Close()

	allocs := testing.AllocsPerRun(1000, func() {
		h, b, ok := s.Alloc()
		if !ok {
			t.Fatal("Alloc failed")
		}
		b[0] = 1
		if err := s.Free(h); err != nil {
			t.Fatalf("Free: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("single-owner Alloc/Free allocs = %v, want 0", allocs)
	}
}

func BenchmarkOffHeapSlabAllocFree(b *testing.B) {
	for _, tc := range []struct {
		name       string
		threadSafe bool
	}{
		{name: "single_owner", threadSafe: false},
		{name: "thread_safe", threadSafe: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s, err := NewOffHeapSlab(TagScratchLease, 128, 64, tc.threadSafe)
			if err != nil {
				b.Fatalf("NewOffHeapSlab: %v", err)
			}
			defer s.Close()
			h, _, ok := s.Alloc()
			if !ok {
				b.Fatal("warmup Alloc failed")
			}
			if err := s.Free(h); err != nil {
				b.Fatalf("warmup Free failed: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h, buf, ok := s.Alloc()
				if !ok {
					b.Fatal("Alloc failed")
				}
				buf[0] = 1
				if err := s.Free(h); err != nil {
					b.Fatalf("Free failed: %v", err)
				}
			}
		})
	}
}
