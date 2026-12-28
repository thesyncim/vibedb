package durable

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestColumnarSlabOffHeapLifecycleAndFallback(t *testing.T) {
	if got := memlife.TagStorageSlab.String(); got != "storage_slab" {
		t.Fatalf("TagStorageSlab.String() = %q, want storage_slab", got)
	}
	slabPool := sharedColumnarSlab()
	if slabPool == nil {
		t.Fatal("expected columnar off-heap TieredSlab to initialize")
	}

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()
	_, _, baseLeaf, _ := slabPool.TierStats(0)
	_, _, baseOv, _ := slabPool.TierStats(1)

	// 1. Sub-64 KiB stays off TieredSlab.
	small := acquireColumnarSlab(16 << 10)
	if small.IsOffHeap() {
		small.Release()
		t.Fatal("sub-64 KiB buffer unexpectedly used off-heap slab")
	}
	_, _, liveLeaf, _ := slabPool.TierStats(0)
	_, _, liveOv, _ := slabPool.TierStats(1)
	if liveLeaf != baseLeaf || liveOv != baseOv {
		small.Release()
		t.Fatal("sub-64 KiB allocation mutated off-heap slab live counts")
	}
	small.Release()

	// 2. 64 KiB leases from tier 0.
	leaf := acquireColumnarSlab(storeio.CommonPrimaryLeafMaxExtentBytes)
	_, _, liveLeaf, _ = slabPool.TierStats(0)
	if !leaf.IsOffHeap() || liveLeaf != baseLeaf+1 {
		leaf.Release()
		t.Fatalf("64 KiB lease offHeap=%v live=%d base=%d", leaf.IsOffHeap(), liveLeaf, baseLeaf)
	}
	leaf.Bytes()[0] = 0x5A
	leaf.Release()
	leaf.Release() // idempotent

	// 3. 128 KiB leases from tier 1.
	ov := acquireColumnarSlab(128 << 10)
	_, _, liveOv, _ = slabPool.TierStats(1)
	if !ov.IsOffHeap() || liveOv != baseOv+1 {
		ov.Release()
		t.Fatalf("128 KiB lease offHeap=%v live=%d base=%d", ov.IsOffHeap(), liveOv, baseOv)
	}
	ov.Bytes()[0] = 0xA5
	ov.Release()
	ov.Release() // idempotent

	// 4. > 256 KiB spills through MmapBackend.
	big := acquireColumnarSlab(512 << 10)
	if !big.IsSpill() {
		big.Release()
		t.Fatal("512 KiB lease did not use MmapBackend spill")
	}
	if got := memlife.LiveBytes(memlife.TagStorageSlab); got <= before.Tags[memlife.TagStorageSlab].LiveBytes {
		big.Release()
		t.Fatalf("TagStorageSlab LiveBytes did not increase: before=%d after=%d",
			before.Tags[memlife.TagStorageSlab].LiveBytes, got)
	}
	big.Release()
	big.Release() // idempotent

	// 5. Exhausting both tiers falls back cleanly to tracked Go heap.
	var holders []memlife.SlabLease
	for {
		l, ok := slabPool.AcquireTier(0, storeio.CommonPrimaryLeafMaxExtentBytes)
		if !ok {
			break
		}
		holders = append(holders, l)
	}
	for {
		l, ok := slabPool.AcquireTier(1, columnarOverflowSlabBytes)
		if !ok {
			break
		}
		holders = append(holders, l)
	}
	defer func() {
		for i := range holders {
			holders[i].Release()
		}
		memlife.AssertDeltaZero(t, before, memlife.TagStorageSlab)
	}()

	fbLeaf := acquireColumnarSlab(storeio.CommonPrimaryLeafMaxExtentBytes)
	fbOv := acquireColumnarSlab(128 << 10)
	if fbLeaf.IsOffHeap() || fbOv.IsOffHeap() {
		fbLeaf.Release()
		fbOv.Release()
		t.Fatal("expected Go heap fallback when slab tiers are full")
	}
	fbLeaf.Bytes()[0] = 1
	fbOv.Bytes()[0] = 2
	fbLeaf.Release()
	fbOv.Release()
}

func TestColumnarOffHeapFullLifecycleZeroLeak(t *testing.T) {
	slabPool := sharedColumnarSlab()
	if slabPool == nil {
		t.Fatal("expected columnar off-heap TieredSlab to initialize")
	}
	_, _, baseLeaf, _ := slabPool.TierStats(0)
	_, _, baseOv, _ := slabPool.TierStats(1)

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	path := filepath.Join(t.TempDir(), "col-offheap.db")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	cols := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "payload", Type: columnbatch.TypeBytes},
	}
	tbl, err := Create(f, Options{
		Durability:   DurabilitySync,
		ColumnarCols: cols,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Build a wide batch whose uncompressed/compressed stripe overflows > 64 KiB.
	const rows = 512
	var wb columnbatch.WideBatch
	wb.ResetSchema(cols...)
	keys := make([][]byte, rows)
	payload := bytes.Repeat([]byte("abcdefghij0123456789"), 20) // 400 B * 512 = 200 KiB
	for i := range rows {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i+1))
		keys[i] = append([]byte(nil), k[:]...)
		wb.Cols[0].AppendInt64(int64(i))
		wb.Cols[1].AppendInt64(int64(100 + i))
		// Mix pseudo-random variation so compression keeps the stripe > 64 KiB.
		rowBuf := make([]byte, len(payload))
		for j := range rowBuf {
			rowBuf[j] = byte((i*31 + j*17) & 0xff)
		}
		wb.Cols[2].AppendBytes(rowBuf)
	}
	wb.Rows = rows

	if err := tbl.PutColumnarWideBatch(keys, &wb, nil, nil); err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}

	// Scan raw stripes and materialize overflow stripe.
	snap, err := tbl.Snapshot()
	if err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}
	var sc ColumnarRawScanScratch
	var stripeBuf []byte
	var seenRows int
	if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
		var mErr error
		stripeBuf, mErr = v.MaterializeStripeInto(stripeBuf[:0])
		if mErr != nil {
			return mErr
		}
		seenRows += v.Rows()
		return nil
	}); err != nil {
		_ = snap.Close()
		_ = tbl.Close()
		t.Fatal(err)
	}
	if seenRows != rows {
		_ = snap.Close()
		_ = tbl.Close()
		t.Fatalf("ScanColumnarRawStripesInto rows=%d, want %d", seenRows, rows)
	}
	if err := snap.Close(); err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}

	// Range scan hits rangeColumnarPrimaryGraphBuffer overflow slab leases.
	var rangeCount int
	if err := tbl.RangeRawCurrent(func(_, _ []byte) error {
		rangeCount++
		return nil
	}); err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}
	if rangeCount != rows {
		_ = tbl.Close()
		t.Fatalf("Range rows=%d, want %d", rangeCount, rows)
	}

	// Expire straddling rows (exercises leafBuf slab lease).
	if _, err := tbl.ExpireWideColumnarBefore(1, 200, nil); err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen, scan, and close.
	rf, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()
	reopened, err := Open(rf, Options{
		Durability:   DurabilitySync,
		ColumnarCols: cols,
	})
	if err != nil {
		t.Fatal(err)
	}
	var afterCount int
	if err := reopened.RangeRawCurrent(func(_, _ []byte) error {
		afterCount++
		return nil
	}); err != nil {
		_ = reopened.Close()
		t.Fatal(err)
	}
	if afterCount != rows-100 {
		_ = reopened.Close()
		t.Fatalf("reopened Range rows=%d, want %d", afterCount, rows-100)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	_, _, liveLeaf, _ := slabPool.TierStats(0)
	_, _, liveOv, _ := slabPool.TierStats(1)
	if liveLeaf != baseLeaf {
		t.Fatalf("columnar leaf slab leaked slots: base=%d live=%d", baseLeaf, liveLeaf)
	}
	if liveOv != baseOv {
		t.Fatalf("columnar overflow slab leaked slots: base=%d live=%d", baseOv, liveOv)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStorageSlab)
}
