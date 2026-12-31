package durable

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func naiveChooseSlot(hash uint64, used [4]uint64) (uint8, bool) {
	start := uint8(hash)
	for step := range storeio.CommonPrimaryLeafWideSlots {
		slot := start + uint8(step)
		if used[slot>>6]&(uint64(1)<<uint(slot&63)) == 0 {
			return slot, true
		}
	}
	return 0, false
}

func TestChooseLargeUnindexedSlotWrapParity(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(1<<16, 64)
	patterns := [][4]uint64{
		{},
		{^uint64(0), 0, 0, 0},
		{^uint64(0), ^uint64(0), ^uint64(0), ^uint64(0) &^ (uint64(1) << 63)},
		{^uint64(0), ^uint64(0), ^uint64(0), ^uint64(0)},
		{0xaaaaaaaaaaaaaaaa, 0x5555555555555555, ^uint64(0), 0x0f0f0f0f0f0f0f0f},
	}
	for pi, used := range patterns {
		for start := range 256 {
			wantSlot, wantOK := naiveChooseSlot(uint64(start), used)
			gotSlot, gotOK := overlay.chooseLargeUnindexedSlotWithAdditional(storeio.BucketID(999), uint64(start), used)
			if gotSlot != wantSlot || gotOK != wantOK {
				t.Fatalf("pattern=%d start=%d: got=(%d,%v) want=(%d,%v)", pi, start, gotSlot, gotOK, wantSlot, wantOK)
			}
		}
	}
}

func TestPrimaryOverlayHotPathsZeroAllocs(t *testing.T) {
	const bucket = storeio.BucketID(7)
	overlay := newTestPrimaryUnifiedOverlay(1<<16, 64)
	keys := make([][]byte, 8)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "k%02d", i)
		p, err := overlay.prepare(bucket, uint64(i+1), uint64(i+1), keys[i], []byte("val"), 0, 0, primaryUnifiedOverlayPut, uint8(i*29))
		if err != nil {
			t.Fatal(err)
		}
		overlay.publish(p)
	}
	var indexes [storeio.CommonPrimaryLeafWideSlots]uint32
	changes := make([]storeio.CompactPrimaryChange, 0, 16)
	var used [4]uint64
	used[0] = ^uint64(0)
	if a := alloctest.PerRun(100, func() {
		if _, ok := overlay.chooseLargeUnindexedSlotWithAdditional(bucket, 13, used); !ok {
			panic("no slot")
		}
		if _, disp, _ := overlay.lookup(bucket, 5, keys[4], 10); disp != primaryUnifiedOverlayValue {
			panic("lookup miss")
		}
		if n, err := overlay.latestBucketRecords(&indexes, bucket, 10); err != nil || n != 8 {
			panic("latest failed")
		}
		if _, err := overlay.appendBucketChanges(changes[:0], bucket, 10); err != nil {
			panic("append failed")
		}
	}); a != 0 {
		t.Fatalf("overlay hot paths allocated %v times warm, want 0", a)
	}
}

func BenchmarkPrimaryOverlayChooseSlot(b *testing.B) {
	const bucket = storeio.BucketID(7)
	overlay := newTestPrimaryUnifiedOverlay(1<<16, 64)
	used := [4]uint64{^uint64(0), ^uint64(0), ^uint64(0) &^ (uint64(1) << 60), ^uint64(0)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if _, ok := overlay.chooseLargeUnindexedSlotWithAdditional(bucket, uint64(i&255), used); !ok {
			b.Fatal("expected slot")
		}
	}
}

func BenchmarkPrimaryOverlayLatestBucketSparse(b *testing.B) {
	const bucket = storeio.BucketID(11)
	overlay := newTestPrimaryUnifiedOverlay(1<<16, 64)
	for i := range 4 {
		k := fmt.Appendf(nil, "k%02d", i)
		p, err := overlay.prepare(bucket, uint64(i+1), uint64(i+1), k, []byte("val"), 0, 0, primaryUnifiedOverlayPut, uint8(i*61))
		if err != nil {
			b.Fatal(err)
		}
		overlay.publish(p)
	}
	var indexes [storeio.CommonPrimaryLeafWideSlots]uint32
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		n, err := overlay.latestBucketRecords(&indexes, bucket, 10)
		if err != nil || n != 4 {
			b.Fatalf("n=%d err=%v", n, err)
		}
	}
}

func BenchmarkPrimaryOverlayLookup(b *testing.B) {
	const bucket = storeio.BucketID(13)
	overlay := newTestPrimaryUnifiedOverlay(1<<16, 64)
	const n = 16
	key := []byte("k00")
	for i := range n {
		p, err := overlay.prepare(bucket, 42, uint64(i+1), key, []byte("val"), 0, 0, primaryUnifiedOverlayPut, 0)
		if err != nil {
			b.Fatal(err)
		}
		overlay.publish(p)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, disp, _ := overlay.lookup(bucket, 42, key, n); disp != primaryUnifiedOverlayValue {
			b.Fatal("miss")
		}
	}
}

func wideFoldBucket(t testing.TB) (*primaryUnifiedOverlay, storeio.BucketID, uint64) {
	t.Helper()
	const bucket = storeio.BucketID(7)
	o := newTestPrimaryUnifiedOverlay(1<<20, 64)
	t.Cleanup(func() {
		if err := o.releaseBacking(); err != nil {
			t.Error(err)
		}
	})
	const generation = 600
	for i := range generation {
		h := uint64(i)*0x9e3779b97f4a7c15 + 1
		slot, ok := o.chooseLargeUnindexedSlot(bucket, h)
		if !ok {
			t.Fatal("no slot")
		}
		p, err := o.prepare(bucket, h, uint64(i+1), fmt.Appendf(nil, "k%04d", i),
			[]byte("value"), 0, 0, primaryUnifiedOverlayPut, slot)
		if err != nil {
			t.Fatal(err)
		}
		o.publish(p)
	}
	return o, bucket, generation
}

func BenchmarkPrimaryOverlayWideFold(b *testing.B) {
	o, bucket, generation := wideFoldBucket(b)
	dst, err := o.appendBucketChanges(nil, bucket, generation)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		dst, err = o.appendBucketChanges(dst[:0], bucket, generation)
		if err != nil || len(dst) != int(generation) {
			b.Fatalf("changes=%d err=%v", len(dst), err)
		}
	}
}

func TestPrimaryOverlayWideFoldZeroAlloc(t *testing.T) {
	o, bucket, generation := wideFoldBucket(t)
	dst := make([]storeio.CompactPrimaryChange, 0, generation)
	fold := func(dst []storeio.CompactPrimaryChange) {
		out, err := o.appendBucketChanges(dst[:0], bucket, generation)
		if err != nil || len(out) != int(generation) || string(out[0].Key) != "k0000" || string(out[len(out)-1].Key) != "k0599" {
			t.Errorf("wide fold changes=%d err=%v", len(out), err)
		}
	}
	fold(dst)
	runtime.GC()
	runtime.GC()
	rows := make([]storeio.CommonPrimaryLeafRecord, 0, generation)
	reps := make([]storeio.CommonPrimaryUnifiedReplacement, 0, generation)
	if got := alloctest.PerRun(5, func() {
		fold(dst)
		applied, err := o.applyBucket(rows[:0], bucket, generation)
		if err != nil || len(applied) != int(generation) {
			t.Fatalf("apply rows=%d err=%v", len(applied), err)
		}
		merged, err := o.mergeBucketRows(rows[:0], nil, bucket, generation)
		if err != nil || len(merged) != int(generation) {
			t.Fatalf("merge rows=%d err=%v", len(merged), err)
		}
		fixed, ok, err := o.primaryUnifiedFixedReplacements(reps[:0], bucket, generation)
		if !ok || err != nil || len(fixed) != int(generation) {
			t.Fatalf("fixed replacements=%d ok=%v err=%v", len(fixed), ok, err)
		}
	}); got != 0 {
		t.Fatalf("wide fold after collection allocated %g objects", got)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			local := make([]storeio.CompactPrimaryChange, 0, generation)
			for range 16 {
				fold(local)
			}
		})
	}
	wg.Wait()
}
