package store

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibejson"
)

func TestStoreIDSetHashChurnAndClone(t *testing.T) {
	var set storeIDSet
	want := make(map[uint32]bool)
	edges := []uint32{0, 1, 7, 8, 9, 31, 32, 1 << 20, ^uint32(0) - 1, ^uint32(0)}
	for _, id := range edges {
		set.add(id)
		set.add(id) // idempotent
		want[id] = true
	}
	for i := uint32(100); i < 300; i++ {
		set.add(i)
		want[i] = true
	}
	if len(set.ids) != len(want) {
		t.Fatalf("len(ids) = %d, want %d", len(set.ids), len(want))
	}
	if len(set.slots) == 0 {
		t.Fatal("expected open-addressed slots to be allocated past linear limit")
	}

	cloned := cloneStoreIDSet(set)
	// Remove half the elements to exercise backward-shift deletion and pos fixups.
	for i := uint32(100); i < 300; i += 2 {
		set.remove(i)
		set.remove(i) // idempotent
		delete(want, i)
	}
	set.remove(0)
	set.remove(^uint32(0))
	delete(want, 0)
	delete(want, ^uint32(0))
	set.remove(999999) // absent

	if len(set.ids) != len(want) {
		t.Fatalf("after remove len(ids) = %d, want %d", len(set.ids), len(want))
	}
	seen := make(map[uint32]bool, len(set.ids))
	for _, id := range set.ids {
		if !want[id] || seen[id] {
			t.Fatalf("unexpected or duplicate id %d", id)
		}
		seen[id] = true
	}
	// Clone must remain intact after mutating set.
	if len(cloned.ids) != len(want)+102 {
		t.Fatalf("clone len(ids) = %d, want %d", len(cloned.ids), len(want)+102)
	}
	// Drain completely and verify slots drop when oversized.
	for _, id := range append([]uint32(nil), set.ids...) {
		set.remove(id)
	}
	if len(set.ids) != 0 || set.slots != nil {
		t.Fatalf("drained set retained ids=%d slots=%d", len(set.ids), len(set.slots))
	}
}

func TestStoreCoverageHashPagesAndDelete(t *testing.T) {
	var cov storeCoverage
	const pages = 64
	ids := make([]uint32, 0, pages*2+2)
	for p := range pages {
		base := uint32(p) << storeCoveragePageShift
		ids = append(ids, base, base+17)
	}
	ids = append(ids, 1<<31, ^uint32(0))
	for _, id := range ids {
		if !cov.mark(id) || cov.mark(id) {
			t.Fatalf("mark(%d) failed set semantics", id)
		}
	}
	if len(cov.ids.slots) == 0 {
		t.Fatal("expected coverage slots to be allocated past linear limit")
	}
	for _, id := range ids {
		if !cov.has(id) {
			t.Fatalf("coverage missing %d", id)
		}
	}
	for i := 0; i < len(ids); i += 2 {
		if !cov.unmark(ids[i]) || cov.unmark(ids[i]) {
			t.Fatalf("unmark(%d) failed set semantics", ids[i])
		}
	}
	for i := 1; i < len(ids); i += 2 {
		if !cov.has(ids[i]) {
			t.Fatalf("coverage lost surviving %d", ids[i])
		}
	}
	for i := 1; i < len(ids); i += 2 {
		if !cov.unmark(ids[i]) {
			t.Fatalf("unmark surviving %d failed", ids[i])
		}
	}
	if cov.ids.ids != nil || cov.pages != nil || cov.ids.slots != nil {
		t.Fatalf("empty coverage retained pageIDs=%d pages=%d slots=%d",
			len(cov.ids.ids), len(cov.pages), len(cov.ids.slots))
	}
}

func TestSegmentWidenedCacheGrowthAndReset(t *testing.T) {
	var cache segmentWidenedCache
	for i := range 40 {
		entries := []vibejson.IndexEntry{{Start: uint32(i), End: uint32(i + 1)}}
		cache.put(i*3, entries)
	}
	if cache.len() != 40 || len(cache.slots) == 0 {
		t.Fatalf("len=%d slots=%d, want 40 and non-empty slots", cache.len(), len(cache.slots))
	}
	for i := range 40 {
		got, ok := cache.get(i * 3)
		if !ok || len(got) != 1 || got[0].Start != uint32(i) {
			t.Fatalf("get(%d) = (%v, %v)", i*3, got, ok)
		}
		if _, ok := cache.get(i*3 + 1); ok {
			t.Fatalf("unexpected hit for %d", i*3+1)
		}
	}
	cache.put(6, []vibejson.IndexEntry{{Start: 999}})
	if got, ok := cache.get(6); !ok || got[0].Start != 999 || cache.len() != 40 {
		t.Fatalf("overwrite get(6) = (%v, %v), len=%d", got, ok, cache.len())
	}
	cache.reset()
	if cache.len() != 0 {
		t.Fatalf("after reset len=%d, want 0", cache.len())
	}
	if _, ok := cache.get(6); ok {
		t.Fatal("stale hit after reset")
	}
}

func TestShapeIDIndexCollisions(t *testing.T) {
	recs := make([]*ShapeRecord, 24)
	var idx shapeIDIndex
	for i := range recs {
		// Force identical fingerprints on every third entry to exercise collision chaining.
		fp := uint64(i / 3)
		recs[i] = &ShapeRecord{fingerprint: fp}
		idx.insertLast(recs[:i+1])
	}
	if len(idx.slots) == 0 {
		t.Fatal("expected shapeIDIndex slots to allocate past linear limit")
	}
	for i, rec := range recs {
		got, ok := idx.find(recs, rec)
		if !ok || int(got) != i {
			t.Fatalf("find(recs[%d]) = (%d, %v)", i, got, ok)
		}
	}
	missing := &ShapeRecord{fingerprint: 0}
	if _, ok := idx.find(recs, missing); ok {
		t.Fatal("found unindexed colliding ShapeRecord")
	}
}

func TestStoreSlabLeaseAndPoolExhaustion(t *testing.T) {
	// Warm the bounded shared TieredSlab before capturing the baseline snapshot
	// because tier backing memory is intentionally retained for the process.
	_ = sharedStoreSlab()
	before := memlife.Snapshot()

	// Exercise small off-heap tier (64 KiB), overflow into large tier (256 KiB),
	// exhaustion fallback to tracked Go heap, and mmap spill (> 256 KiB).
	totalSlots := storeSlabSmallSlots + storeSlabLargeSlots
	leases := make([]memlife.SlabLease, 0, totalSlots+2)
	for range totalSlots + 2 {
		l := acquireStoreSlab(storeSlabMinBytes)
		if len(l.Bytes()) != storeSlabMinBytes {
			t.Fatalf("small lease len = %d, want %d", len(l.Bytes()), storeSlabMinBytes)
		}
		l.Bytes()[0] = 0x5a
		leases = append(leases, l)
	}
	if !leases[0].IsOffHeap() {
		t.Fatal("expected first 64 KiB lease to be off-heap")
	}
	if !leases[storeSlabSmallSlots].IsOffHeap() {
		t.Fatal("expected overflow past 64 KiB tier to use 256 KiB off-heap tier")
	}
	if leases[len(leases)-1].IsOffHeap() {
		t.Fatal("expected lease past both slab tiers to fall back to Go heap")
	}
	for i := range leases {
		leases[i].Release()
		leases[i].Release() // idempotent
	}

	large := acquireStoreSlab(storeSlabLargeBytes)
	if !large.IsOffHeap() || len(large.Bytes()) != storeSlabLargeBytes {
		t.Fatalf("large lease offHeap=%v len=%d", large.IsOffHeap(), len(large.Bytes()))
	}
	large.Release()

	mmapLease := acquireStoreSlab(storeSlabLargeBytes + 4096)
	if !mmapLease.IsSpill() || len(mmapLease.Bytes()) != storeSlabLargeBytes+4096 {
		t.Fatalf("mmap lease isSpill=%v len=%d", mmapLease.IsSpill(), len(mmapLease.Bytes()))
	}
	mmapLease.Release()

	memlife.AssertDeltaZero(t, before, memlife.TagStorageSlab)
}

func TestStoreRowLayoutBufAndPackedIndexOffHeapZeroLeak(t *testing.T) {
	_ = sharedStoreSlab()
	before := memlife.Snapshot()

	// >= 16384 uint32 rows -> >= 64 KiB off-heap slab.
	layouts := newStoreRowLayoutBuf(16384)
	if !layouts.slab.IsOffHeap() {
		t.Fatal("expected 16384-row layout buffer to be off-heap")
	}
	for i := range layouts.len() {
		layouts.set(i, storeMakeOwnedRowLayout(uint8(i&7), uint32(i), i&1 == 0))
	}
	for i := range layouts.len() {
		got := layouts.get(i)
		tpl, ok := got.template()
		if got.kind() != uint8(i&7) || ok != (i&1 == 0) || (ok && tpl != uint32(i)) {
			t.Fatalf("row %d mismatch: got kind=%d tpl=%d ok=%v", i, got.kind(), tpl, ok)
		}
	}
	layouts.release()

	// >= 4096 groups -> >= 64 KiB transient span + arena off-heap slabs in packIndex.
	var bulk storeIndexBulkMap
	const groups = 4096
	bulk.reserve(groups)
	for i := range groups {
		bulk.add(uint64(i)*0x9e3779b97f4a7c15+1, uint32(i&63), uint64(1)<<uint(i&63))
	}
	packed, err := bulk.packIndex()
	if err != nil {
		t.Fatalf("packIndex: %v", err)
	}
	if packed == nil || packed.fingerprints != groups {
		t.Fatalf("packed fingerprints mismatch: %v", packed)
	}
	packed.release()

	memlife.AssertDeltaZero(t, before, memlife.TagStorageSlab)
}

func TestStoreBuilderLargeTemplateZeroSlabLeak(t *testing.T) {
	const count = 16384
	b, err := NewBuilder(Options{})
	if err != nil {
		t.Fatal(err)
	}
	doc := []byte(`{"user":{"id":1,"role":"member"},"meta":{"region":"us-east-1"}}`)
	for i := range count {
		if err := b.Append(fmt.Appendf(nil, "k%05d", i), doc); err != nil {
			t.Fatal(err)
		}
	}
	_ = sharedStoreSlab()
	before := memlife.Snapshot()
	tbl, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if tbl.Len() != count {
		t.Fatalf("table len = %d, want %d", tbl.Len(), count)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStorageSlab)
}
