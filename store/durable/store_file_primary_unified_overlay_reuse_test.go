package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestPrimaryUnifiedOverlayLatestBucketRecordsFailsClosed(t *testing.T) {
	const bucket = storeio.BucketID(41)
	t.Run("same-slot-different-key", func(t *testing.T) {
		overlay := newTestPrimaryUnifiedOverlay(
			64<<10, primaryUnifiedOverlayBuckets,
		)
		for generation, key := range [...]string{"first", "second"} {
			prepared, err := overlay.prepare(
				bucket, uint64(generation+1), uint64(generation+1),
				[]byte(key), []byte("v"), 0, 0,
				primaryUnifiedOverlayPut, 7,
			)
			if err != nil {
				t.Fatal(err)
			}
			overlay.publish(prepared)
		}
		var indexes [storeio.CommonPrimaryLeafWideSlots]uint32
		count, err := overlay.latestBucketRecords(&indexes, bucket, 2)
		// A leaf may have more waiting rows than slots, so its rows share them.
		if count != 2 || err != nil {
			t.Fatalf("two keys of one slot = %d,%v, want both", count, err)
		}
	})

	t.Run("same-key-different-slots", func(t *testing.T) {
		overlay := newTestPrimaryUnifiedOverlay(
			64<<10, primaryUnifiedOverlayBuckets,
		)
		for generation, slot := range [...]uint8{7, 19} {
			prepared, err := overlay.prepare(
				bucket, 1, uint64(generation+1),
				[]byte("duplicate"), []byte("v"), 0, 0,
				primaryUnifiedOverlayPut, slot,
			)
			if err != nil {
				t.Fatal(err)
			}
			overlay.publish(prepared)
		}
		var indexes [storeio.CommonPrimaryLeafWideSlots]uint32
		count, err := overlay.latestBucketRecords(&indexes, bucket, 2)
		if count != 0 || !errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("duplicate key slots = %d,%v, want 0,corrupt", count, err)
		}
	})

	t.Run("too-many-final-keys", func(t *testing.T) {
		overlay := newTestPrimaryUnifiedOverlay(
			64<<10, primaryUnifiedOverlayBuckets,
		)
		for index := 0; index <= storeio.CommonPrimaryLeafWideSlots; index++ {
			key := fmt.Appendf(nil, "key-%03d", index)
			prepared, err := overlay.prepare(
				bucket, uint64(index+1), uint64(index+1), key, []byte("v"),
				1, 1, primaryUnifiedOverlayPut, uint8(index),
			)
			if err != nil {
				t.Fatalf("prepare %d: %v", index, err)
			}
			overlay.publish(prepared)
		}
		var indexes [storeio.CommonPrimaryLeafWideSlots]uint32
		count, err := overlay.latestBucketRecords(
			&indexes, bucket, storeio.CommonPrimaryLeafWideSlots+1,
		)
		if count != 0 || !errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("latest overflow = %d,%v, want 0,corrupt", count, err)
		}
	})

	t.Run("corrupt-chain", func(t *testing.T) {
		overlay := newTestPrimaryUnifiedOverlay(
			64<<10, primaryUnifiedOverlayBuckets,
		)
		prepared, err := overlay.prepare(
			bucket, 1, 1, []byte("key"), []byte("value"),
			1, 1, primaryUnifiedOverlayPut, 1,
		)
		if err != nil {
			t.Fatal(err)
		}
		overlay.publish(prepared)
		overlay.records[0].bucketPrevious = 1
		var indexes [storeio.CommonPrimaryLeafWideSlots]uint32
		count, err := overlay.latestBucketRecords(&indexes, bucket, 1)
		if count != 0 || !errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("latest corrupt chain = %d,%v, want 0,corrupt", count, err)
		}
	})

	t.Run("nonmonotonic-generation", func(t *testing.T) {
		overlay := newTestPrimaryUnifiedOverlay(
			64<<10, primaryUnifiedOverlayBuckets,
		)
		for generation := uint64(1); generation <= 2; generation++ {
			prepared, err := overlay.prepare(
				bucket, 1, generation, []byte("key"), []byte("value"),
				0, 0, primaryUnifiedOverlayPut, 1,
			)
			if err != nil {
				t.Fatal(err)
			}
			overlay.publish(prepared)
		}
		overlay.records[0].generation = 2
		var indexes [storeio.CommonPrimaryLeafWideSlots]uint32
		count, err := overlay.latestBucketRecords(&indexes, bucket, 2)
		if count != 0 || !errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("latest nonmonotonic chain = %d,%v, want 0,corrupt", count, err)
		}
	})

	t.Run("future-head-before-watermarks", func(t *testing.T) {
		overlay := newTestPrimaryUnifiedOverlay(
			64<<10, primaryUnifiedOverlayBuckets,
		)
		first, err := overlay.prepare(
			bucket, 1, 1, []byte("key"), []byte("first"),
			1, 1, primaryUnifiedOverlayPut, 1,
		)
		if err != nil {
			t.Fatal(err)
		}
		overlay.publish(first)
		future, err := overlay.prepare(
			bucket, 1, 2, []byte("key"), []byte("second"),
			0, 0, primaryUnifiedOverlayPut, 1,
		)
		if err != nil {
			t.Fatal(err)
		}
		// Match publish's first visibility word while count and used still name
		// generation 1. An old snapshot must skip the initialized future record.
		overlay.setBucketHead(future.bucketSlot, future.index+1)
		var indexes [storeio.CommonPrimaryLeafWideSlots]uint32
		count, err := overlay.latestBucketRecords(&indexes, bucket, 1)
		if err != nil || count != 1 || indexes[0] != 0 {
			t.Fatalf("latest across future head = %v,%d,%v, want [0]",
				indexes[:count], count, err)
		}
	})
}

func TestPrimaryUnifiedOverlaySameSizeArenaReuseAppendsRecord(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(
		64<<10, primaryUnifiedOverlayBuckets,
	)
	key := []byte("same-size-key")
	first := []byte("first-value")
	second := []byte("other-value")
	const (
		bucket = storeio.BucketID(19)
		hash   = uint64(0x1234)
		slot   = uint8(7)
	)
	prepared, err := overlay.prepare(
		bucket, hash, 2, key, first, 3, 0,
		primaryUnifiedOverlayPut, slot,
	)
	if err != nil {
		t.Fatal(err)
	}
	overlay.publish(prepared)
	used := overlay.used.Load()
	oldKeyOffset := overlay.records[0].keyOffset
	oldValueOffset := overlay.records[0].valueOff
	if overlay.canReuseSameSizeArena(
		bucket, hash, key, second, slot, 1,
	) {
		t.Fatal("record newer than the journal watermark was reusable")
	}
	if !overlay.canReuseSameSizeArena(
		bucket, hash, key, second, slot, 2,
	) {
		t.Fatal("journal-covered same-size replacement was not reusable")
	}

	reused, ok := overlay.prepareSameSizeArenaReuse(
		bucket, hash, 3, key, second, slot, 2,
		overlay.maxLeafBytes, storeio.CommonPrimaryUnifiedScalarPatch{},
	)
	if !ok {
		t.Fatal("prepareSameSizeArenaReuse declined an eligible record")
	}
	overlay.publish(reused)
	if got := overlay.count.Load(); got != 2 {
		t.Fatalf("record count = %d, want two distinct metadata records", got)
	}
	if got := overlay.used.Load(); got != used {
		t.Fatalf("arena used = %d, want unchanged %d", got, used)
	}
	latest := &overlay.records[1]
	if latest.keyOffset != oldKeyOffset ||
		latest.valueOff != oldValueOffset {
		t.Fatalf("reused offsets = %d/%d, want %d/%d",
			latest.keyOffset, latest.valueOff,
			oldKeyOffset, oldValueOffset)
	}
	value, disposition, gotSlot := overlay.lookup(bucket, hash, key, 3)
	if disposition != primaryUnifiedOverlayValue || gotSlot != slot ||
		!bytes.Equal(value, second) {
		t.Fatalf("latest lookup = %q,%d,%d", value, disposition, gotSlot)
	}

	entries, complete, err := overlay.checkpointEntries(
		make([]storeio.RecoveryBatchEntry, 0, 1), 2, 3,
	)
	if err != nil || !complete || len(entries) != 1 ||
		!bytes.Equal(entries[0].Key, key) ||
		!bytes.Equal(entries[0].Value, second) {
		t.Fatalf("checkpoint entries = %#v complete=%v err=%v",
			entries, complete, err)
	}
	if overlay.canReuseSameSizeArena(
		bucket, hash, key, []byte("different-size"), slot, 3,
	) {
		t.Fatal("different-size replacement was reusable")
	}

	insert := newTestPrimaryUnifiedOverlay(
		64<<10, primaryUnifiedOverlayBuckets,
	)
	inserted, err := insert.prepare(
		bucket, hash, 2, key, first, len(first), 1,
		primaryUnifiedOverlayPut, slot,
	)
	if err != nil {
		t.Fatal(err)
	}
	insert.publish(inserted)
	if insert.canReuseSameSizeArena(
		bucket, hash, key, second, slot, 2,
	) {
		t.Fatal("insert record arena was reusable")
	}
}

func TestPrimaryUnifiedOverlayBucketDirectoryPressure(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(
		64<<10, primaryUnifiedOverlayBuckets,
	)
	for index := range primaryUnifiedOverlayBuckets {
		key := fmt.Appendf(nil, "k%d", index)
		prepared, err := overlay.prepare(
			storeio.BucketID(index+1), uint64(index+1), uint64(index+1),
			key, []byte("v"), 1, 1, primaryUnifiedOverlayPut, uint8(index),
		)
		if err != nil {
			t.Fatalf("prepare bucket %d: %v", index, err)
		}
		overlay.publish(prepared)
	}
	if got := overlay.bucketCount.Load(); got != primaryUnifiedOverlayBuckets {
		t.Fatalf("bucket count = %d, want %d", got, primaryUnifiedOverlayBuckets)
	}
	_, err := overlay.prepare(
		storeio.BucketID(primaryUnifiedOverlayBuckets+1),
		primaryUnifiedOverlayBuckets+1,
		primaryUnifiedOverlayBuckets+1,
		[]byte("overflow"), []byte("v"), 1, 1,
		primaryUnifiedOverlayPut, 1,
	)
	if !errors.Is(err, storeio.ErrPageCachePinned) {
		t.Fatalf("overflow distinct bucket error = %v", err)
	}
	// Reusing one of the admitted buckets remains legal at the exact limit.
	if _, err := overlay.prepare(
		1, 1, primaryUnifiedOverlayBuckets+1,
		[]byte("k0"), []byte("new"), 2, 0,
		primaryUnifiedOverlayPut, 0,
	); err != nil {
		t.Fatalf("existing bucket at directory limit: %v", err)
	}
}

func TestPrimaryUnifiedOverlayDirtyByteAdmission(t *testing.T) {
	const (
		maxLeaf = uint32(64 << 10)
		parents = uint32(4 * 4096)
	)
	budget := uint64(4<<10+parents) + uint64(8<<10+parents)
	overlay := newPrimaryUnifiedOverlay(
		64<<10, 3, budget, maxLeaf, parents,
	)
	publishExact := func(bucket storeio.BucketID, leafBytes uint32) {
		t.Helper()
		key := fmt.Appendf(nil, "exact-%d", bucket)
		prepared, err := overlay.prepareWithLeafBytes(
			bucket, uint64(bucket), uint64(bucket), key, []byte("v"),
			0, 0, primaryUnifiedOverlayPut, 0, leafBytes,
		)
		if err != nil {
			t.Fatalf("prepare exact bucket %d: %v", bucket, err)
		}
		overlay.publish(prepared)
	}
	publishExact(1, 4<<10)
	if got, want := overlay.dirtyBytes.Load(), uint64(4<<10+parents); got != want {
		t.Fatalf("one exact bucket bytes = %d, want %d", got, want)
	}
	// A non-certified mutation in the same bucket must upgrade to MaxPageSize;
	// this budget cannot cover it, so admission fails before publication.
	if _, err := overlay.prepare(
		1, 1, 2, []byte("exact-1"), []byte("other"),
		4, 0, primaryUnifiedOverlayPut, 0,
	); !errors.Is(err, storeio.ErrPageCachePinned) {
		t.Fatalf("uncertified reservation upgrade = %v, want pressure", err)
	}
	if got, want := overlay.dirtyBytes.Load(), uint64(4<<10+parents); got != want {
		t.Fatalf("failed upgrade changed dirty bytes = %d, want %d", got, want)
	}
	publishExact(2, 8<<10)
	if got := overlay.dirtyBytes.Load(); got != budget {
		t.Fatalf("complete exact budget = %d, want %d", got, budget)
	}
	if _, err := overlay.prepareWithLeafBytes(
		3, 3, 3, []byte("exact-3"), []byte("v"),
		0, 0, primaryUnifiedOverlayPut, 0, 4<<10,
	); !errors.Is(err, storeio.ErrPageCachePinned) {
		t.Fatalf("dirty-byte overflow = %v, want pressure", err)
	}
	overlay.markFolded(2, true)
	if got := overlay.dirtyBytes.Load(); got != 0 {
		t.Fatalf("recycled dirty bytes = %d, want zero", got)
	}

	upgrade := newPrimaryUnifiedOverlay(
		64<<10, 1, uint64(maxLeaf+parents), maxLeaf, parents,
	)
	prepared, err := upgrade.prepareWithLeafBytes(
		1, 1, 1, []byte("upgrade"), []byte("first"),
		0, 0, primaryUnifiedOverlayPut, 0, 4<<10,
	)
	if err != nil {
		t.Fatal(err)
	}
	upgrade.publish(prepared)
	prepared, err = upgrade.prepare(
		1, 1, 2, []byte("upgrade"), []byte("other"),
		0, 0, primaryUnifiedOverlayPut, 0,
	)
	if err != nil {
		t.Fatalf("covered max-leaf upgrade: %v", err)
	}
	upgrade.publish(prepared)
	if got, want := upgrade.dirtyBytes.Load(), uint64(maxLeaf+parents); got != want {
		t.Fatalf("upgraded dirty bytes = %d, want %d", got, want)
	}

	downgrade := newPrimaryUnifiedOverlay(
		64<<10, 1, uint64(maxLeaf+parents), maxLeaf, parents,
	)
	prepared, err = downgrade.prepareWithLeafReservation(
		1, 1, 1, []byte("restore"), nil,
		-16, -1, primaryUnifiedOverlayDelete, 7,
		4<<10, true, storeio.CommonPrimaryUnifiedScalarPatch{},
	)
	if err != nil {
		t.Fatalf("prepare wide tombstone: %v", err)
	}
	downgrade.publish(prepared)
	slot, found := downgrade.bucketSlot(1)
	if !found {
		t.Fatal("wide tombstone bucket missing")
	}
	if got := downgrade.buckets[slot].wideKeys.Load(); got != 1 {
		t.Fatalf("wide tombstone keys = %d, want 1", got)
	}
	if got, want := downgrade.dirtyBytes.Load(), uint64(maxLeaf+parents); got != want {
		t.Fatalf("wide tombstone bytes = %d, want %d", got, want)
	}
	prepared, err = downgrade.prepareWithLeafReservation(
		1, 1, 2, []byte("restore"), []byte("fixed"),
		16, 1, primaryUnifiedOverlayPut, 7,
		4<<10, false, storeio.CommonPrimaryUnifiedScalarPatch{},
	)
	if err != nil {
		t.Fatalf("prepare certified restore: %v", err)
	}
	downgrade.publish(prepared)
	if got := downgrade.buckets[slot].wideKeys.Load(); got != 0 {
		t.Fatalf("restored wide keys = %d, want 0", got)
	}
	if got, want := downgrade.buckets[slot].reservedBytes.Load(), uint32(4<<10+parents); got != want {
		t.Fatalf("restored reservation = %d, want %d", got, want)
	}
	if got, want := downgrade.dirtyBytes.Load(), uint64(4<<10+parents); got != want {
		t.Fatalf("restored dirty bytes = %d, want %d", got, want)
	}
	if got := downgrade.records[0].reservationWide; got != 1 {
		t.Fatalf("old tombstone reservation metadata = %d, want immutable wide", got)
	}
}

func TestPrimaryUnifiedOverlayBucketDirectoryPinnedSnapshotIsGenerationSafe(t *testing.T) {
	built, keys, _ := buildFilePrimaryCorpus(t, 1_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(
		t, built, options, "primary-overlay-directory-pinned.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	key := []byte(keys[500])
	first := []byte(`{"window":"first","id":500}`)
	second := []byte(`{"window":"other","id":500}`)
	third := []byte(`{"window":"third","id":500}`)
	canonical := canonicalDocs(t, [][]byte{first, second, third})
	first, second, third = canonical[0], canonical[1], canonical[2]
	if _, err := collection.Put(key, first); err != nil {
		t.Fatal(err)
	}
	// The public snapshot contract first materializes the overlay and then
	// leases that rooted generation, so its point reads and ordered scans name
	// the same base.
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put(key, second); err != nil {
		t.Fatal(err)
	}
	// An active generation lease does not veto append-only overlay publication.
	// The immutable generation-stamped record remains invisible to the older
	// snapshot while current readers use it directly.
	overlay := collection.overlay()
	if !overlay.hasPending() || overlay.bucketCount.Load() != 1 ||
		overlay.count.Load() != 1 {
		t.Fatalf(
			"snapshot overlay = pending %v, buckets %d, records %d; want true/1/1",
			overlay.hasPending(), overlay.bucketCount.Load(), overlay.count.Load(),
		)
	}
	got, ok, err := snapshot.AppendRaw(nil, key)
	if err != nil || !ok || !bytes.Equal(got, first) {
		t.Fatalf("pinned point read = %q,%v,%v, want %q", got, ok, err, first)
	}
	var (
		scanned int
		scanGot []byte
	)
	if err := snapshot.RangeRaw(func(gotKey, value []byte) error {
		scanned++
		if bytes.Equal(gotKey, key) {
			scanGot = append(scanGot[:0], value...)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if scanned != 1_000 || !bytes.Equal(scanGot, first) {
		t.Fatalf(
			"pinned ordered scan = %d rows, target %q, want 1000/%q",
			scanned, scanGot, first,
		)
	}
	got, ok, err = collection.AppendRaw(nil, key)
	if err != nil || !ok || !bytes.Equal(got, second) {
		t.Fatalf("live point read = %q,%v,%v, want %q", got, ok, err, second)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}

	// Once the lease exits, the next replacement appends to the same exact
	// one-bucket directory without requiring a materialization boundary.
	if _, err := collection.Put(key, third); err != nil {
		t.Fatal(err)
	}
	if !overlay.hasPending() || overlay.bucketCount.Load() != 1 ||
		overlay.count.Load() != 2 {
		t.Fatalf(
			"continued overlay = pending %v, buckets %d, records %d; want true/1/2",
			overlay.hasPending(), overlay.bucketCount.Load(), overlay.count.Load(),
		)
	}
	got, ok, err = collection.AppendRaw(nil, key)
	if err != nil || !ok || !bytes.Equal(got, third) {
		t.Fatalf("resumed point read = %q,%v,%v, want %q", got, ok, err, third)
	}
}

// TestPrimaryUnifiedOverlayFirstWriteUsesHashedBucketSlot guards against
// passing pendingBucketInfo's pre-initialization sentinel (slot=0, found=false)
// into prepareWithResolvedBucket. Publishing the first record into slot 0
// orphans it from subsequent hashed lookups, allowing the next insert to reuse
// the same row slot and leak stale exact-index postings.
func TestPrimaryUnifiedOverlayFirstWriteUsesHashedBucketSlot(t *testing.T) {
	overlay := newLazyPrimaryUnifiedOverlay(
		16<<10, 4, 4*uint64(64<<10+4*4096), 64<<10, 4*4096,
	)
	const bucket = storeio.BucketID(19)
	const slotA = uint8(244)

	// Before ensureBacking, pendingBucketInfo returns (slot=0, found=false).
	info := overlay.pendingBucketInfo(bucket)
	if info.found || info.slot != 0 {
		t.Fatalf("pre-init pendingBucketInfo = (%d, %v), want (0, false)", info.slot, info.found)
	}

	first, err := overlay.prepareWithResolvedBucket(
		bucket, 0x101, 1, []byte("k1"), []byte("v1"),
		16, 1, primaryUnifiedOverlayPut, slotA,
		4<<10, true, storeio.CommonPrimaryUnifiedScalarPatch{},
		true, false,
		true, info.slot, info.found,
	)
	if err != nil {
		t.Fatalf("prepare first write: %v", err)
	}
	wantSlot, _ := overlay.bucketSlot(bucket)
	if wantSlot == 0 {
		t.Fatalf("expected non-zero hashed bucket slot for bucket %d", bucket)
	}
	if first.bucketSlot != wantSlot {
		t.Fatalf("first write used bucketSlot=%d, want hashed slot %d", first.bucketSlot, wantSlot)
	}
	overlay.publish(first)

	// Second lookup must see the first record as active with slotA occupied.
	after := overlay.pendingBucketInfo(bucket)
	if !after.found || !after.active || after.rows != 1 || after.slot != wantSlot {
		t.Fatalf("post-publish pendingBucketInfo = %+v, want found/active rows=1 slot=%d", after, wantSlot)
	}
	if after.insertSlots[slotA>>6]&(uint64(1)<<uint(slotA&63)) == 0 {
		t.Fatalf("slot %d not marked occupied in insertSlots=%#x", slotA, after.insertSlots)
	}
}

func TestPrimaryUnifiedOverlayLifecycleNoLeaks(t *testing.T) {
	if !ownProcess(t) {
		return
	}
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	// 1. tableOwned overlay: ensureBacking -> Close -> double Close -> ensureBacking after Close.
	o := newLazyPrimaryUnifiedOverlay(
		64<<10, 8, 4*uint64(64<<10+4*4096), 64<<10, 4*4096,
	)
	o.tableOwned = true
	o.ensureBacking()
	if o.arenaRegion != nil && memlife.LiveBytes(memlife.TagStorageSlab) <= before.Tags[memlife.TagStorageSlab].LiveBytes {
		t.Fatalf("TagStorageSlab did not increase after ensureBacking: before=%d after=%d",
			before.Tags[memlife.TagStorageSlab].LiveBytes, memlife.LiveBytes(memlife.TagStorageSlab))
	}
	if err := o.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := o.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	o.ensureBacking()
	if o.block != nil || o.arenaRegion != nil || o.directoryReady.Load() {
		t.Fatalf("ensureBacking after Close resurrected overlay: block=%v arenaRegion=%v ready=%v",
			o.block, o.arenaRegion, o.directoryReady.Load())
	}

	// 2. Lazy unallocated overlay: Close before ensureBacking must never allocate later.
	lazy := newLazyPrimaryUnifiedOverlay(
		64<<10, 8, 4*uint64(64<<10+4*4096), 64<<10, 4*4096,
	)
	lazy.tableOwned = true
	if err := lazy.Close(); err != nil {
		t.Fatalf("lazy Close: %v", err)
	}
	lazy.ensureBacking()
	if lazy.block != nil || lazy.arenaRegion != nil || lazy.records != nil || lazy.directoryReady.Load() {
		t.Fatalf("lazy ensureBacking after Close allocated backing")
	}

	// 3. Concurrent ensureBacking and Close race check.
	for range 16 {
		co := newLazyPrimaryUnifiedOverlay(
			64<<10, 8, 4*uint64(64<<10+4*4096), 64<<10, 4*4096,
		)
		co.tableOwned = true
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			co.ensureBacking()
		}()
		go func() {
			defer wg.Done()
			if err := co.Close(); err != nil {
				t.Errorf("concurrent Close: %v", err)
			}
		}()
		wg.Wait()
		if err := co.Close(); err != nil {
			t.Fatalf("final Close: %v", err)
		}
		if co.block != nil || co.arenaRegion != nil || co.directoryReady.Load() {
			t.Fatalf("concurrent overlay still holds backing after final Close")
		}
	}

	// 4. Heap-backed overlay detaches all slices on Close.
	heap := newPrimaryUnifiedOverlay(
		64<<10, 8, 4*uint64(64<<10+4*4096), 64<<10, 4*4096,
	)
	if err := heap.Close(); err != nil {
		t.Fatalf("heap Close: %v", err)
	}
	if heap.records != nil || heap.heads != nil || heap.buckets != nil || heap.arena != nil ||
		heap.directSlots != nil || heap.scalarSlots != nil || heap.directoryReady.Load() {
		t.Fatalf("heap Close left backing slices attached")
	}

	memlife.AssertDeltaZero(t, before, memlife.TagStoreMem, memlife.TagStorageSlab)
}

func TestPrimaryUnifiedOverlayArenaOffHeapChurn(t *testing.T) {
	for _, typ := range []reflect.Type{
		reflect.TypeFor[primaryUnifiedOverlayDirectSlot](),
		reflect.TypeFor[primaryUnifiedOverlayScalarSlot](),
	} {
		if at := offHeapPointer(typ); at != "" {
			t.Fatalf("%v holds a Go pointer: %s", typ, at)
		}
	}
	if !ownProcess(t) {
		return
	}
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	f, err := os.Create(filepath.Join(t.TempDir(), "overlay-offheap.vjc"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	tbl, err := Create(f, Options{
		ResidentBytes: 64 << 20,
		Backend:       BackendPortable,
	})
	if err != nil {
		t.Fatal(err)
	}

	var keyBuf [32]byte
	for round := range 4 {
		for i := range 256 {
			k := fmt.Appendf(keyBuf[:0], "k/%06d", i)
			doc := fmt.Appendf(nil, `{"id":%d,"round":%d}`, i, round)
			if _, err := tbl.Put(k, doc); err != nil {
				_ = tbl.Close()
				t.Fatalf("round %d put %d: %v", round, i, err)
			}
		}
		if err := tbl.Flush(); err != nil {
			_ = tbl.Close()
			t.Fatalf("round %d flush: %v", round, err)
		}
		if round == 0 {
			o := tbl.overlay()
			if o == nil || o.arenaRegion == nil {
				_ = tbl.Close()
				t.Fatal("expected table overlay arenaRegion backed by memlife.TagStorageSlab")
			}
			if got := memlife.LiveBytes(memlife.TagStorageSlab); got < uint64(o.backingBytes)+before.Tags[memlife.TagStorageSlab].LiveBytes {
				_ = tbl.Close()
				t.Fatalf("TagStorageSlab live=%d below backingBytes=%d + before=%d",
					got, o.backingBytes, before.Tags[memlife.TagStorageSlab].LiveBytes)
			}
		}
	}
	slabBeforeClose := memlife.LiveBytes(memlife.TagStorageSlab)
	if slabBeforeClose <= before.Tags[memlife.TagStorageSlab].LiveBytes {
		_ = tbl.Close()
		t.Fatalf("expected active TagStorageSlab bytes before Close")
	}
	if err := tbl.Close(); err != nil {
		t.Fatalf("tbl.Close: %v", err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStoreMem, memlife.TagStorageSlab)
}

func TestPrimaryUnifiedOverlayOversizedKeyLookupFailsClosed(t *testing.T) {
	overlay := newPrimaryUnifiedOverlay(
		64<<10, 8, 4*uint64(64<<10+4*4096), 64<<10, 4*4096,
	)
	defer overlay.Close()

	shortKey := []byte("abc")
	const hash = uint64(0x123456789abcdef0)
	prepared, err := overlay.prepare(
		1, hash, 1, shortKey, []byte(`{"x":1}`), 0, 1, primaryUnifiedOverlayPut, 0,
	)
	if err != nil {
		t.Fatal(err)
	}
	overlay.publish(prepared)

	// A 65536+3 byte key truncates to uint16(3) == len("abc") without guards.
	oversized := make([]byte, (1<<16)+len(shortKey))
	copy(oversized, shortKey)

	if _, disp, _, _ := overlay.lookupWithWide(1, hash, oversized, 1); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("lookupWithWide(oversized) disp=%v, want missing", disp)
	}
	if _, disp, _, _ := overlay.lookupPending(1, hash, oversized); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("lookupPending(oversized) disp=%v, want missing", disp)
	}
	if _, _, _, _, _, _, _, _, _, hit := overlay.probeDirectSlot(1, hash, oversized, 1); hit {
		t.Fatal("probeDirectSlot(oversized) unexpectedly hit")
	}
	if _, ok := overlay.sameSizeReusableRecord(1, hash, oversized, 7, 0, 1); ok {
		t.Fatal("sameSizeReusableRecord(oversized) unexpectedly matched")
	}
	if wide, err := overlay.pendingKeyReservationWide(1, hash, oversized); err != nil || wide {
		t.Fatalf("pendingKeyReservationWide(oversized) = (%v, %v), want (false, nil)", wide, err)
	}
	// The genuine short key must still resolve cleanly.
	if val, disp, _, _ := overlay.lookupWithWide(1, hash, shortKey, 1); disp != primaryUnifiedOverlayValue || !bytes.Equal(val, []byte(`{"x":1}`)) {
		t.Fatalf("lookupWithWide(shortKey) = (%q, %v), want value", val, disp)
	}
}
