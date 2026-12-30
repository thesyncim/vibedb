package durable

import (
	"sync/atomic"
	"testing"
	"unsafe"
)

func TestPrimaryUnifiedOverlayAlignment(t *testing.T) {
	o := newLazyPrimaryUnifiedOverlay(64<<10, 16, 1<<20, 64<<10, 4<<10)
	if o == nil {
		t.Fatal("newLazyPrimaryUnifiedOverlay returned nil")
	}
	o.tableOwned = true
	o.ensureBacking()
	defer func() {
		if err := o.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()
	if uintptr(unsafe.Pointer(&o.records[0]))%unsafe.Alignof(primaryUnifiedOverlayRecord{}) != 0 {
		t.Fatal("records misaligned")
	}
	if uintptr(unsafe.Pointer(&o.heads[0]))%unsafe.Alignof(atomic.Uint32{}) != 0 {
		t.Fatal("heads misaligned")
	}
	if uintptr(unsafe.Pointer(&o.buckets[0]))%unsafe.Alignof(primaryUnifiedOverlayBucket{}) != 0 {
		t.Fatal("buckets misaligned")
	}
	if uintptr(unsafe.Pointer(&o.bucketsUsed[0]))%unsafe.Alignof(atomic.Uint64{}) != 0 {
		t.Fatal("bucketsUsed misaligned")
	}
	if uintptr(unsafe.Pointer(&o.directSlots[0]))%unsafe.Alignof(primaryUnifiedOverlayDirectSlot{}) != 0 {
		t.Fatal("directSlots misaligned")
	}
	if uintptr(unsafe.Pointer(&o.scalarSlots[0]))%unsafe.Alignof(primaryUnifiedOverlayScalarSlot{}) != 0 {
		t.Fatal("scalarSlots misaligned")
	}
}

func TestFileFreeScratchSliceGuards(t *testing.T) {
	buf := make([]byte, 32)
	if got := fileFreeScratchSlice[uint64](buf, 0, 0); got != nil {
		t.Fatalf("count=0 returned non-nil slice: %v", got)
	}
	if got := fileFreeScratchSlice[uint64](buf, 8, 2); len(got) != 2 {
		t.Fatalf("expected len 2, got %d", len(got))
	}
	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s did not panic", name)
			}
		}()
		fn()
	}
	assertPanics("misaligned offset", func() {
		_ = fileFreeScratchSlice[uint64](buf, 4, 1)
	})
	assertPanics("out-of-bounds count", func() {
		_ = fileFreeScratchSlice[uint64](buf, 16, 3)
	})
}

func TestPackedDurableStructCeilings(t *testing.T) {
	if got := unsafe.Sizeof(Database{}); got > 288 {
		t.Errorf("Database size %d > 288", got)
	}
	if got := unsafe.Sizeof(Snapshot{}); got > 280 {
		t.Errorf("Snapshot size %d > 280", got)
	}
	if got := unsafe.Sizeof(primaryUnifiedOverlay{}); got > 1480 {
		t.Errorf("primaryUnifiedOverlay size %d > 1480", got)
	}
	if got := unsafe.Sizeof(primaryUnifiedOverlayBucket{}); got > 208 {
		t.Errorf("primaryUnifiedOverlayBucket size %d > 208", got)
	}
	if got := unsafe.Sizeof(primaryUnifiedOverlayPrepared{}); got > 40 {
		t.Errorf("primaryUnifiedOverlayPrepared size %d > 40", got)
	}
	if got := unsafe.Sizeof(primaryUnifiedOverlayBatchMutation{}); got > 152 {
		t.Errorf("primaryUnifiedOverlayBatchMutation size %d > 152", got)
	}
	if got := unsafe.Sizeof(primaryUnifiedOverlayBatchBucket{}); got > 176 {
		t.Errorf("primaryUnifiedOverlayBatchBucket size %d > 176", got)
	}
}
