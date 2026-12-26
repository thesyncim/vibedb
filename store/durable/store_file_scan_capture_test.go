package durable

import (
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestPrimaryCurrentScanOverlayCaptureCleanAndDirty(t *testing.T) {
	overlay := newPrimaryUnifiedOverlay(1<<20, 16, 4<<20, 4096, 4096)
	if overlay == nil {
		t.Fatal("nil overlay")
	}
	overlay.directoryReady.Store(true)

	// Clean overlay (bucketCount == 0) must not allocate or touch the 16 KiB directory.
	got, err := capturePrimaryCurrentScanOverlay(nil, overlay)
	if err != nil {
		t.Fatalf("clean capture error: %v", err)
	}
	if got != nil {
		t.Fatalf("clean capture returned non-nil capture")
	}
	if got.head(storeio.BucketID(7)) != 0 {
		t.Fatalf("nil capture head != 0")
	}

	// Populate two dirty slots directly and verify capture, lookup, and clearDirty reuse.
	const (
		bucketA = storeio.BucketID(11)
		bucketB = storeio.BucketID(29)
	)
	mask := uint32(primaryUnifiedOverlayBucketTable - 1)
	slotA := primaryUnifiedOverlayBucketHash(bucketA) & mask
	slotB := primaryUnifiedOverlayBucketHash(bucketB) & mask
	if slotB == slotA {
		slotB = (slotB + 1) & mask
	}
	overlay.records[0] = primaryUnifiedOverlayRecord{generation: 2, bucket: uint32(bucketA)}
	overlay.records[1] = primaryUnifiedOverlayRecord{generation: 2, bucket: uint32(bucketB)}
	overlay.setBucketHead(slotA, 1)
	overlay.setBucketHead(slotB, 2)
	overlay.bucketCount.Store(2)

	got, err = capturePrimaryCurrentScanOverlay(got, overlay)
	if err != nil {
		t.Fatalf("dirty capture error: %v", err)
	}
	if got == nil || !got.dirty {
		t.Fatalf("dirty capture did not mark dirty")
	}
	if h := got.head(bucketA); h != 1 {
		t.Fatalf("bucketA head = %d, want 1", h)
	}
	if h := got.head(bucketB); h != 2 {
		t.Fatalf("bucketB head = %d, want 2", h)
	}
	if h := got.head(storeio.BucketID(999)); h != 0 {
		t.Fatalf("missing bucket head = %d, want 0", h)
	}

	// Clearing via a clean overlay transition must wipe only dirty slots and leave no stale heads.
	overlay.setBucketHead(slotA, 0)
	overlay.setBucketHead(slotB, 0)
	overlay.bucketCount.Store(0)
	got, err = capturePrimaryCurrentScanOverlay(got, overlay)
	if err != nil {
		t.Fatalf("post-clean capture error: %v", err)
	}
	if got.dirty {
		t.Fatalf("post-clean capture still marked dirty")
	}
	if got.bucket[slotA] != 0 || got.bucket[slotB] != 0 {
		t.Fatalf("stale slots remain: A=%d B=%d", got.bucket[slotA], got.bucket[slotB])
	}
	for w, m := range got.dirtyMask {
		if m != 0 {
			t.Fatalf("dirtyMask[%d] = %#x, want 0", w, m)
		}
	}
	releasePrimaryCurrentScanOverlayCapture(got)

	allocs := alloctest.PerRun(200, func() {
		c, cErr := capturePrimaryCurrentScanOverlay(nil, overlay)
		if cErr != nil || c != nil {
			t.Fatalf("warm clean capture failed: %v %v", c, cErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm clean capture allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkPrimaryCurrentScanOverlayCaptureClean(b *testing.B) {
	overlay := newPrimaryUnifiedOverlay(1<<20, 16, 4<<20, 4096, 4096)
	overlay.directoryReady.Store(true)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		got, err := capturePrimaryCurrentScanOverlay(nil, overlay)
		if err != nil || got != nil {
			b.Fatal(err)
		}
	}
}

// Folding one leaf must not hide a leaf that its place in the directory pushed
// further along the probe sequence.
func TestPrimaryCurrentScanOverlayCaptureAfterDisplacingLeafFolds(t *testing.T) {
	overlay := newPrimaryUnifiedOverlay(1<<20, 16, 4<<20, 4096, 4096)
	const mask = uint32(primaryUnifiedOverlayBucketTable - 1)
	first := storeio.BucketID(11)
	second := first + 1
	for primaryUnifiedOverlayBucketHash(second)&mask != primaryUnifiedOverlayBucketHash(first)&mask {
		second++
	}
	for at, bucket := range []storeio.BucketID{first, second} {
		prepared, err := overlay.prepareBatch(uint64(at+1), []primaryUnifiedOverlayBatchMutation{{
			bucket: bucket, hash: uint64(at + 1), key: []byte{'k', byte('0' + at)}, value: []byte(`{"n":1}`),
			rawDelta: 7, countDelta: 1, kind: primaryUnifiedOverlayPut, fixedLeafBytes: 4096, reservationWide: true,
		}})
		if err != nil {
			t.Fatal(err)
		}
		overlay.publishBatch(&prepared)
	}
	overlay.markBucketFolded(first, 2)
	got, err := capturePrimaryCurrentScanOverlay(nil, overlay)
	if err != nil {
		t.Fatal(err)
	}
	defer releasePrimaryCurrentScanOverlayCapture(got)
	if a, b := got.head(first), got.head(second); a != 0 || b != 2 {
		t.Fatalf("heads = %d, %d, want 0, 2", a, b)
	}
}

func TestPrimaryCurrentScanCaptureCacheSurvivesGCAndBoundsCap(t *testing.T) {
	DrainPrimaryCurrentScanCaptureCache()
	t.Cleanup(DrainPrimaryCurrentScanCaptureCache)

	ptrs := make([]*primaryCurrentScanOverlayCapture, primaryCurrentScanCaptureCacheCap+3)
	for i := range ptrs {
		ptrs[i] = new(primaryCurrentScanOverlayCapture)
		releasePrimaryCurrentScanOverlayCapture(ptrs[i])
	}
	retained := 0
	for i := range primaryCurrentScanCaptureSlots {
		if primaryCurrentScanCaptureSlots[i].Load() != nil {
			retained++
		}
	}
	if retained != primaryCurrentScanCaptureCacheCap {
		t.Fatalf("retained %d capture dirs, want cap %d", retained, primaryCurrentScanCaptureCacheCap)
	}

	runtime.GC()
	runtime.GC()
	got := acquirePrimaryCurrentScanOverlayCapture()
	found := false
	for i := range primaryCurrentScanCaptureCacheCap {
		if got == ptrs[i] {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("cached overlay capture directory was dropped across GC")
	}
	releasePrimaryCurrentScanOverlayCapture(got)

	if a := alloctest.PerRun(500, func() {
		d := acquirePrimaryCurrentScanOverlayCapture()
		releasePrimaryCurrentScanOverlayCapture(d)
	}); a != 0 {
		t.Fatalf("warm capture acquire/release allocs = %.2f, want 0", a)
	}

	DrainPrimaryCurrentScanCaptureCache()
	for i := range primaryCurrentScanCaptureSlots {
		if primaryCurrentScanCaptureSlots[i].Load() != nil {
			t.Fatalf("slot %d still populated after DrainPrimaryCurrentScanCaptureCache", i)
		}
	}
}

func BenchmarkPrimaryCurrentScanOverlayCaptureDirty(b *testing.B) {
	overlay := newPrimaryUnifiedOverlay(1<<20, 16, 4<<20, 4096, 4096)
	overlay.directoryReady.Store(true)
	const bucketA = storeio.BucketID(11)
	mask := uint32(primaryUnifiedOverlayBucketTable - 1)
	slotA := primaryUnifiedOverlayBucketHash(bucketA) & mask
	overlay.records[0] = primaryUnifiedOverlayRecord{generation: 2, bucket: uint32(bucketA)}
	overlay.setBucketHead(slotA, 1)
	overlay.bucketCount.Store(1)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		got, err := capturePrimaryCurrentScanOverlay(nil, overlay)
		if err != nil || got == nil {
			b.Fatal(err)
		}
		releasePrimaryCurrentScanOverlayCapture(got)
	}
}
