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
	leafPool := sharedColumnarLeafSlab()
	ovPool := sharedColumnarOverflowSlab()
	if leafPool == nil || ovPool == nil {
		t.Fatal("expected columnar off-heap slab pools to initialize")
	}

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()
	baseLeaf := leafPool.LiveSlots()
	baseOv := ovPool.LiveSlots()

	// 1. Sub-64 KiB stays on Go heap.
	small := acquireColumnarSlab(16 << 10)
	if small.isOffHeap() {
		small.release()
		t.Fatal("sub-64 KiB buffer unexpectedly used off-heap slab")
	}
	if leafPool.LiveSlots() != baseLeaf || ovPool.LiveSlots() != baseOv {
		small.release()
		t.Fatal("sub-64 KiB allocation mutated off-heap slab live counts")
	}
	small.release()

	// 2. 64 KiB leases from leaf slab.
	leaf := acquireColumnarSlab(storeio.CommonPrimaryLeafMaxExtentBytes)
	if !leaf.isOffHeap() || leafPool.LiveSlots() != baseLeaf+1 {
		leaf.release()
		t.Fatalf("64 KiB lease offHeap=%v live=%d base=%d", leaf.isOffHeap(), leafPool.LiveSlots(), baseLeaf)
	}
	leaf.buf[0] = 0x5A
	leaf.release()
	leaf.release() // idempotent

	// 3. 128 KiB leases from overflow slab.
	ov := acquireColumnarSlab(128 << 10)
	if !ov.isOffHeap() || ovPool.LiveSlots() != baseOv+1 {
		ov.release()
		t.Fatalf("128 KiB lease offHeap=%v live=%d base=%d", ov.isOffHeap(), ovPool.LiveSlots(), baseOv)
	}
	ov.buf[0] = 0xA5
	ov.release()
	ov.release() // idempotent

	// 4. > 256 KiB leases from MmapBackend.
	big := acquireColumnarSlab(512 << 10)
	if big.region == nil {
		big.release()
		t.Fatal("512 KiB lease did not use MmapBackend region")
	}
	if got := memlife.LiveBytes(memlife.TagStorageSlab); got <= before.Tags[memlife.TagStorageSlab].LiveBytes {
		big.release()
		t.Fatalf("TagStorageSlab LiveBytes did not increase: before=%d after=%d",
			before.Tags[memlife.TagStorageSlab].LiveBytes, got)
	}
	big.release()
	big.release() // idempotent

	// 5. Pool exhaustion falls back cleanly to Go heap.
	var leafHolders, ovHolders []memlife.SlabHandle
	for {
		h, _, ok := leafPool.Alloc()
		if !ok {
			break
		}
		leafHolders = append(leafHolders, h)
	}
	for {
		h, _, ok := ovPool.Alloc()
		if !ok {
			break
		}
		ovHolders = append(ovHolders, h)
	}
	defer func() {
		for _, h := range leafHolders {
			if err := leafPool.Free(h); err != nil {
				t.Errorf("free leaf holder: %v", err)
			}
		}
		for _, h := range ovHolders {
			if err := ovPool.Free(h); err != nil {
				t.Errorf("free overflow holder: %v", err)
			}
		}
		memlife.AssertDeltaZero(t, before, memlife.TagStorageSlab)
	}()

	fbLeaf := acquireColumnarSlab(storeio.CommonPrimaryLeafMaxExtentBytes)
	fbOv := acquireColumnarSlab(128 << 10)
	if fbLeaf.isOffHeap() || fbOv.isOffHeap() {
		fbLeaf.release()
		fbOv.release()
		t.Fatal("expected Go heap fallback when slab pools are full")
	}
	fbLeaf.buf[0] = 1
	fbOv.buf[0] = 2
	fbLeaf.release()
	fbOv.release()
}

func TestColumnarOffHeapFullLifecycleZeroLeak(t *testing.T) {
	leafPool := sharedColumnarLeafSlab()
	ovPool := sharedColumnarOverflowSlab()
	if leafPool == nil || ovPool == nil {
		t.Fatal("expected columnar off-heap slab pools to initialize")
	}
	baseLeaf := leafPool.LiveSlots()
	baseOv := ovPool.LiveSlots()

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

	if leafPool.LiveSlots() != baseLeaf {
		t.Fatalf("columnar leaf slab leaked slots: base=%d live=%d", baseLeaf, leafPool.LiveSlots())
	}
	if ovPool.LiveSlots() != baseOv {
		t.Fatalf("columnar overflow slab leaked slots: base=%d live=%d", baseOv, ovPool.LiveSlots())
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStorageSlab)
}
