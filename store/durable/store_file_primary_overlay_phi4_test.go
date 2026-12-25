package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestMultiSlotOverlayUnitAndCorrupt(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(2<<20, primaryUnifiedOverlayBuckets)
	const bucket = storeio.BucketID(7)
	const nKeys = 1024 // > 256 guarantees uint8 slot collisions and multiSlot=true

	want := make(map[string]string, nKeys)
	keys := make([][]byte, nKeys)
	hashes := make([]uint64, nKeys)
	gen := uint64(0)

	// 1. Insert 1,024 distinct keys into one bucket.
	for i := range nKeys {
		k := fmt.Appendf(nil, "k-%05d", i)
		h := uint64(i)*0x9e3779b97f4a7c15 + 1
		v := fmt.Sprintf(`{"v":%d}`, i)
		keys[i], hashes[i] = k, h
		slot, ok := overlay.chooseLargeUnindexedSlot(bucket, h)
		if !ok {
			t.Fatalf("chooseLargeUnindexedSlot failed at %d", i)
		}
		gen++
		p, err := overlay.prepareWithLeafReservation(
			bucket, h, gen, k, []byte(v),
			0, 0, primaryUnifiedOverlayPut, slot, 4096, false,
			overlayRecordZeroPatch(),
		)
		if err != nil {
			t.Fatalf("prepare insert %d: %v", i, err)
		}
		overlay.publish(p)
		want[string(k)] = v
	}
	if !overlay.bucketMultiSlot(bucket) {
		t.Fatal("expected multiSlot=true after >256 distinct keys in one bucket")
	}

	// 2. Overwrite every 3rd key twice (newest gen must win), delete every 5th,
	//    delete+restore every 7th.
	for i := range nKeys {
		if i%3 == 0 {
			for round := 1; round <= 2; round++ {
				v := fmt.Sprintf(`{"v":%d,"r":%d}`, i, round)
				_, _, slot := overlay.lookup(bucket, hashes[i], keys[i], gen)
				gen++
				p, err := overlay.prepareWithLeafReservation(
					bucket, hashes[i], gen, keys[i], []byte(v),
					0, 0, primaryUnifiedOverlayPut, slot, 4096, false,
					overlayRecordZeroPatch(),
				)
				if err != nil {
					t.Fatalf("prepare update %d.%d: %v", i, round, err)
				}
				overlay.publish(p)
				want[string(keys[i])] = v
			}
		}
		if i%5 == 0 {
			_, _, slot := overlay.lookup(bucket, hashes[i], keys[i], gen)
			gen++
			p, err := overlay.prepareWithLeafReservation(
				bucket, hashes[i], gen, keys[i], nil,
				0, 0, primaryUnifiedOverlayDelete, slot, 4096, false,
				overlayRecordZeroPatch(),
			)
			if err != nil {
				t.Fatalf("prepare delete %d: %v", i, err)
			}
			overlay.publish(p)
			delete(want, string(keys[i]))
		}
		if i%7 == 0 {
			v := fmt.Sprintf(`{"v":%d,"restored":true}`, i)
			_, _, slot := overlay.lookup(bucket, hashes[i], keys[i], gen)
			gen++
			p, err := overlay.prepareWithLeafReservation(
				bucket, hashes[i], gen, keys[i], []byte(v),
				0, 0, primaryUnifiedOverlayPut, slot, 4096, false,
				overlayRecordZeroPatch(),
			)
			if err != nil {
				t.Fatalf("prepare restore %d: %v", i, err)
			}
			overlay.publish(p)
			want[string(keys[i])] = v
		}
	}

	// 3. Verify appendLatestBucketRecords (sorted + exact dedup).
	var stack [storeio.CommonPrimaryLeafWideSlots]uint16
	gotIdx, err := overlay.appendLatestBucketRecords(stack[:0], bucket, gen)
	if err != nil {
		t.Fatalf("appendLatestBucketRecords: %v", err)
	}
	if len(gotIdx) != nKeys {
		t.Fatalf("got %d latest records, want %d", len(gotIdx), nKeys)
	}
	var prev []byte
	for i, idx := range gotIdx {
		rec := &overlay.records[idx]
		k := overlay.arena[rec.keyOffset : rec.keyOffset+uint32(rec.keyLen)]
		if i > 0 && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("not strictly sorted at %d: %q >= %q", i, prev, k)
		}
		prev = k
		expVal, alive := want[string(k)]
		if !alive {
			if rec.kind != primaryUnifiedOverlayDelete {
				t.Fatalf("key %q expected tombstone, got kind=%d", k, rec.kind)
			}
			continue
		}
		val := overlay.arena[rec.valueOff : rec.valueOff+rec.valueLen]
		if rec.kind != primaryUnifiedOverlayPut || string(val) != expVal {
			t.Fatalf("key %q got (%d,%q), want (put,%q)", k, rec.kind, val, expVal)
		}
	}

	// 4. Verify appendBucketChanges (column merge caller).
	changes, err := overlay.appendBucketChanges(nil, bucket, gen)
	if err != nil {
		t.Fatalf("appendBucketChanges: %v", err)
	}
	if len(changes) != nKeys {
		t.Fatalf("appendBucketChanges len=%d, want %d", len(changes), nKeys)
	}

	// 5. Verify warm zero-alloc on multiSlot pooled scratch (after warmup).
	buf := make([]uint16, 0, nKeys)
	if allocs := alloctest.PerRun(20, func() {
		out, err := overlay.appendLatestBucketRecordsUnordered(buf[:0], bucket, gen)
		if err != nil || len(out) != nKeys {
			t.Fatalf("multiSlot unordered: len=%d err=%v", len(out), err)
		}
		buf = out
	}); allocs != 0 {
		t.Fatalf("multiSlot appendLatestBucketRecordsUnordered allocs=%.2f, want 0", allocs)
	}

	// 6. Verify primaryUnifiedFixedReplacements accepts >256 all-Put multiSlot bucket.
	putOnly := newTestPrimaryUnifiedOverlay(2<<20, primaryUnifiedOverlayBuckets)
	pg := uint64(0)
	for i := range 600 {
		k := fmt.Appendf(nil, "p-%05d", i)
		h := uint64(i)*0x9e3779b97f4a7c15 + 3
		slot, ok := putOnly.chooseLargeUnindexedSlot(bucket, h)
		if !ok {
			t.Fatalf("putOnly chooseLargeUnindexedSlot failed at %d", i)
		}
		pg++
		p, err := putOnly.prepareWithLeafReservation(
			bucket, h, pg, k, []byte(`{"x":1}`),
			0, 0, primaryUnifiedOverlayPut, slot, 4096, false,
			overlayRecordZeroPatch(),
		)
		if err != nil {
			t.Fatalf("putOnly prepare %d: %v", i, err)
		}
		putOnly.publish(p)
	}
	reps := make([]storeio.CommonPrimaryUnifiedReplacement, 0, 1024)
	reps, ok, err := putOnly.primaryUnifiedFixedReplacements(reps, bucket, pg)
	if err != nil || !ok || len(reps) != 600 {
		t.Fatalf("primaryUnifiedFixedReplacements: len=%d ok=%v err=%v", len(reps), ok, err)
	}

	// 7. Verify same-generation duplicate key fails closed on multiSlot bucket.
	dupKey := fmt.Appendf(nil, "dup-key")
	dupHash := uint64(0xdeadbeef)
	pg++
	p1, err := putOnly.prepareWithLeafReservation(
		bucket, dupHash, pg, dupKey, []byte(`{"d":1}`),
		0, 0, primaryUnifiedOverlayPut, 1, 4096, false,
		overlayRecordZeroPatch(),
	)
	if err != nil {
		t.Fatal(err)
	}
	putOnly.publish(p1)
	p2, err := putOnly.prepareWithLeafReservation(
		bucket, dupHash, pg, dupKey, []byte(`{"d":2}`),
		0, 0, primaryUnifiedOverlayPut, 2, 4096, false,
		overlayRecordZeroPatch(),
	)
	if err != nil {
		t.Fatal(err)
	}
	putOnly.publish(p2)
	if _, err := putOnly.appendLatestBucketRecords(stack[:0], bucket, pg); !errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
		t.Fatalf("expected ErrCommonPrimaryLeafCorrupt for same-gen dup key, got %v", err)
	}

	// 8. Verify non-recycling markBucketFolded keeps multiSlot=true, while full recycle clears it.
	overlay.markBucketFolded(bucket, gen)
	if !overlay.bucketMultiSlot(bucket) {
		t.Fatal("non-recycling markBucketFolded must preserve multiSlot for older snapshots")
	}
	overlay.markFolded(gen, true)
	if overlay.bucketMultiSlot(bucket) {
		t.Fatal("full recycle markFolded(gen, true) must clear multiSlot")
	}
}

func TestMultiSlotEndToEndLargeUnindexed(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "phi4-e2e-*.vdb")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := Create(f, Options{
		Durability:         DurabilityBufferedVisible,
		Backend:            BackendPortable,
		CheckpointStrength: CheckpointFilesystem,
		ResidentBytes:      64 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	const n = 5000
	keys := make([][]byte, n)
	want := make(map[string]string, n)
	for i := range n {
		k := []byte(fmt.Sprintf("doc-%06d", i))
		v := fmt.Sprintf(`{"id":%d,"score":%d}`, i, i)
		keys[i] = k
		want[string(k)] = v
		if _, err := tbl.Put(k, []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	foldsBefore := tbl.primaryOverlayPressureFolds.Load()

	// Update 2,000 distinct keys (>> 256/leaf), overwrite some twice, delete some, restore some.
	for i := range 2000 {
		v := fmt.Sprintf(`{"id":%d,"score":%d}`, i, i+10000)
		want[string(keys[i])] = v
		if _, err := tbl.Put(keys[i], []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("after 2000 puts: folds=%d", tbl.primaryOverlayPressureFolds.Load()-foldsBefore)
	for i := 0; i < 400; i += 2 {
		v := fmt.Sprintf(`{"id":%d,"score":%d}`, i, i+20000)
		want[string(keys[i])] = v
		if _, err := tbl.Put(keys[i], []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("after 200 overwrites: folds=%d", tbl.primaryOverlayPressureFolds.Load()-foldsBefore)
	if got := tbl.primaryOverlayPressureFolds.Load() - foldsBefore; got != 0 {
		t.Fatalf("expected 0 premature pressure folds for 2000 distinct puts + 200 overwrites, got %d", got)
	}
	for i := 100; i < 300; i++ {
		if _, err := tbl.Delete(keys[i]); err != nil {
			t.Fatal(err)
		}
		delete(want, string(keys[i]))
	}
	t.Logf("after 200 deletes: folds=%d", tbl.primaryOverlayPressureFolds.Load()-foldsBefore)
	for i := 100; i < 150; i++ {
		v := fmt.Sprintf(`{"id":%d,"score":%d}`, i, i+30000)
		want[string(keys[i])] = v
		if _, err := tbl.Put(keys[i], []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("after 50 restores: folds=%d", tbl.primaryOverlayPressureFolds.Load()-foldsBefore)

	verify := func(phase string) {
		t.Helper()
		var buf []byte
		for i := range n {
			var found bool
			buf, found, err = tbl.AppendRaw(buf[:0], keys[i])
			if err != nil {
				t.Fatalf("%s AppendRaw(%s): %v", phase, keys[i], err)
			}
			exp, alive := want[string(keys[i])]
			if found != alive || (alive && string(buf) != exp) {
				t.Fatalf("%s AppendRaw(%s) = (%v,%q), want (%v,%q)", phase, keys[i], found, buf, alive, exp)
			}
		}
		seen := make(map[string]string, len(want))
		var prev []byte
		if err := tbl.RangeRawCurrent(func(k, v []byte) error {
			if len(prev) > 0 && bytes.Compare(prev, k) >= 0 {
				t.Fatalf("%s scan out of order: %q >= %q", phase, prev, k)
			}
			prev = append(prev[:0], k...)
			seen[string(k)] = string(v)
			return nil
		}); err != nil {
			t.Fatalf("%s RangeRawCurrent: %v", phase, err)
		}
		if len(seen) != len(want) {
			t.Fatalf("%s scan count=%d, want %d", phase, len(seen), len(want))
		}
		for k, v := range want {
			if seen[k] != v {
				t.Fatalf("%s scan key=%s got=%q want=%q", phase, k, seen[k], v)
			}
		}
	}

	verify("pre-flush")
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	verify("post-flush")
}
