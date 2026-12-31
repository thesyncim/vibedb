package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func openTestColumnarTable(t *testing.T, specs []columnbatch.ColSpec, opts Options) *Table {
	t.Helper()
	path := filepath.Join(t.TempDir(), "col.vjc")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts.ColumnarCols = specs
	if opts.Durability == 0 {
		opts.Durability = DurabilitySync
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })
	return tbl
}

func makeTestWideBatch(specs []columnbatch.ColSpec, rows int, allNull bool) (*columnbatch.WideBatch, [][]byte) {
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	wb.Rows = rows
	nw := columnbatch.NullWords(rows)
	for c := range wb.Cols {
		col := &wb.Cols[c]
		col.Rows = rows
		col.Nulls = make([]uint64, nw)
		if allNull {
			for r := range rows {
				col.SetNull(r)
			}
		}
		// WideBatch inputs own full typed vectors even for NULL rows.
		// A decoded all-NULL column may omit them, as tested below.
		switch specs[c].Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			col.I64 = make([]int64, rows)
			for r := range rows {
				col.I64[r] = int64(r)
			}
		case columnbatch.TypeFloat64:
			col.F64 = make([]float64, rows)
			for r := range rows {
				col.F64[r] = float64(r)
			}
		case columnbatch.TypeBool:
			col.Bools = make([]uint64, nw)
			for r := range rows {
				if r%2 == 0 {
					col.Bools[r>>6] |= uint64(1) << uint(r&63)
				}
			}
		}
	}
	keys := make([][]byte, rows)
	for r := range rows {
		var kb [8]byte
		binary.BigEndian.PutUint64(kb[:], uint64(r+1))
		keys[r] = append([]byte(nil), kb[:]...)
	}
	return &wb, keys
}

func TestWideCacheAllNull(t *testing.T) {
	specs := []columnbatch.ColSpec{
		{Name: "i", Type: columnbatch.TypeInt64},
		{Name: "f", Type: columnbatch.TypeFloat64},
		{Name: "b", Type: columnbatch.TypeBool},
	}
	const rows = 512
	srcCols := make([]columnbatch.Column, len(specs))
	nw := columnbatch.NullWords(rows)
	for i, sp := range specs {
		c := &srcCols[i]
		c.Init(sp)
		c.Rows = rows
		c.Nulls = make([]uint64, nw)
		for r := range rows {
			c.SetNull(r)
		}
	}
	tbl := openTestColumnarTable(t, specs, Options{})
	var entry columnarOverflowDirEntry
	cached := getOrInitWideDecodedCols(&entry, len(specs), rows)
	cloned := make([]*columnbatch.Column, len(specs))
	for i := range srcCols {
		cloned[i] = tbl.cloneColumnImmutable(&srcCols[i], i)
		cached.slots[i].Store(cloned[i])
		switch specs[i].Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if len(cloned[i].I64) < rows {
				t.Fatalf("col %s I64 len = %d, want >= %d", specs[i].Name, len(cloned[i].I64), rows)
			}
		case columnbatch.TypeFloat64:
			if len(cloned[i].F64) < rows {
				t.Fatalf("col %s F64 len = %d, want >= %d", specs[i].Name, len(cloned[i].F64), rows)
			}
		case columnbatch.TypeBool:
			if len(cloned[i].Bools) < nw {
				t.Fatalf("col %s Bools len = %d, want >= %d", specs[i].Name, len(cloned[i].Bools), nw)
			}
		}
	}
	var dst columnbatch.Batch
	if !tbl.tryLockFreeWideCacheCopy(&entry, 0, rows, nil, &dst) {
		t.Fatal("missing cached all-NULL columns")
	}
	if dst.Rows != rows {
		t.Fatalf("dst.Rows = %d, want %d", dst.Rows, rows)
	}
	// Also test short slices directly against copyColumnRangeInto.
	for i := range srcCols {
		var dc columnbatch.Column
		copyColumnRangeInto(&dc, &srcCols[i], 10, 100)
		if dc.Rows != 100 || !dc.IsNull(0) || !dc.IsNull(99) {
			t.Fatalf("short slice col %s unexpected result", specs[i].Name)
		}
	}
	// And end-to-end wide block with all-NULL values.
	wb, keys := makeTestWideBatch(specs, 256, true)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatal(err)
	}
	var batch columnbatch.Batch
	gotRows := 0
	if err := tbl.ScanColumnarInto(nil, &batch, func(b *columnbatch.Batch) error {
		gotRows += b.Rows
		for i := range b.Cols {
			for r := range b.Rows {
				if !b.Cols[i].IsNull(r) {
					t.Fatalf("non-NULL value at column %d row %d", i, r)
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if gotRows != 256 {
		t.Fatalf("gotRows = %d, want 256", gotRows)
	}
}

func TestScanColumnarRangeSingleLeaf(t *testing.T) {
	specs := []columnbatch.ColSpec{
		{Name: "v", Type: columnbatch.TypeInt64},
	}
	tbl := openTestColumnarTable(t, specs, Options{Durability: DurabilityBufferedVisible})
	wb, keys := makeTestWideBatch(specs, 16, false)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatal(err)
	}
	var dst columnbatch.Batch
	got := 0
	if err := tbl.ScanColumnarRangeInto(nil, nil, false, []int{0}, &dst, nil, func(b *columnbatch.Batch, s, e int) error {
		got += e - s
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got != 16 {
		t.Fatalf("got %d rows, want 16", got)
	}
	// Update single-leaf table via PutColumnarBatch so router is authoritative.
	var upd columnbatch.Batch
	upd.ResetSchema(specs...)
	upd.Rows = 16
	upd.Cols[0].Rows = 16
	upd.Cols[0].I64 = make([]int64, 16)
	for i := range 16 {
		upd.Cols[0].I64[i] = int64(100 + i)
	}
	if err := tbl.PutColumnarBatch(keys, &upd); err != nil {
		t.Fatal(err)
	}
	got = 0
	var first int64 = -1
	if err := tbl.ScanColumnarRangeInto(nil, nil, false, []int{0}, &dst, nil, func(b *columnbatch.Batch, s, e int) error {
		if first == -1 && s < e {
			first = b.Cols[0].I64[s]
		}
		got += e - s
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got != 16 || first != 100 {
		t.Fatalf("after PutColumnarBatch: got=%d first=%d, want 16, 100", got, first)
	}
}

func TestColumnarLinearizability(t *testing.T) {
	specs := []columnbatch.ColSpec{
		{Name: "v", Type: columnbatch.TypeInt64},
	}
	tbl := openTestColumnarTable(t, specs, Options{Durability: DurabilityBufferedVisible})
	wb, keys := makeTestWideBatch(specs, 64, false)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 4)

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer stop.Store(true)
		var batch columnbatch.Batch
		batch.ResetSchema(specs...)
		batch.Rows = 1
		batch.Cols[0].Rows = 1
		batch.Cols[0].I64 = make([]int64, 1)
		for i := range 100 {
			batch.Cols[0].I64[0] = int64(i)
			if err := tbl.PutColumnarBatch(keys[:1], &batch); err != nil {
				errCh <- err
				return
			}
		}
	}()

	wg.Add(3)
	for range 3 {
		go func() {
			defer wg.Done()
			var dst columnbatch.Batch
			for !stop.Load() {
				if _, err := tbl.GetColumnarInto(keys[0], []int{0}, &dst); err != nil {
					errCh <- err
					return
				}
				if err := tbl.ScanColumnarInto([]int{0}, &dst, func(*columnbatch.Batch) error { return nil }); err != nil {
					errCh <- err
					return
				}
				if err := tbl.ScanColumnarRangeInto(nil, nil, false, []int{0}, &dst, nil, func(*columnbatch.Batch, int, int) error { return nil }); err != nil {
					errCh <- err
					return
				}
				if _, _, err := tbl.ContainsAnyColumnarKey(keys[:2]); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestDecodeColumnarLeafLease(t *testing.T) {
	specs := []columnbatch.ColSpec{
		{Name: "v", Type: columnbatch.TypeInt64},
		{Name: "p", Type: columnbatch.TypeBytes},
	}
	tbl := openTestColumnarTable(t, specs, Options{Durability: DurabilityBufferedVisible})
	const rows = 256
	wb, keys := makeTestWideBatch(specs, rows, false)
	wb.Cols[1].Refs = make([]uint64, rows)
	payload := make([]byte, 1024)
	for r := range rows {
		off := len(wb.Cols[1].Arena)
		wb.Cols[1].Arena = append(wb.Cols[1].Arena, payload...)
		wb.Cols[1].Refs[r] = columnbatch.PackRef(off, len(payload))
	}
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatal(err)
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer stop.Store(true)
		var batch columnbatch.Batch
		batch.ResetSchema(specs...)
		batch.Rows = 1
		batch.Cols[0].Rows = 1
		batch.Cols[0].I64 = make([]int64, 1)
		batch.Cols[1].Rows = 1
		batch.Cols[1].Refs = []uint64{columnbatch.PackRef(0, 4)}
		batch.Cols[1].Arena = []byte("abcd")
		for i := range 60 {
			batch.Cols[0].I64[0] = int64(i)
			if err := tbl.PutColumnarBatch(keys[:1], &batch); err != nil {
				errCh <- fmt.Errorf("writer: %w", err)
				return
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		var dst columnbatch.Batch
		for !stop.Load() {
			var snap Snapshot
			if err := tbl.SnapshotInto(&snap); err != nil {
				errCh <- err
				return
			}
			if err := snap.ScanColumnarInto([]int{0}, &dst, func(*columnbatch.Batch) error { return nil }); err != nil {
				_ = snap.Close()
				errCh <- fmt.Errorf("reader: %w", err)
				return
			}
			if err := snap.Close(); err != nil {
				errCh <- err
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestAppendAndPutWideBatch(t *testing.T) {
	specs := []columnbatch.ColSpec{
		{Name: "v", Type: columnbatch.TypeInt64},
	}
	tbl := openTestColumnarTable(t, specs, Options{Durability: DurabilityBufferedVisible})
	if _, err := tbl.Put([]byte{0, 0, 0, 0, 0, 0, 0, 1}, []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	wb, keys := makeTestWideBatch(specs, 8, false)
	for i := range keys {
		binary.BigEndian.PutUint64(keys[i], uint64(100+i))
	}
	if err := tbl.AppendColumnarWideBatch(keys, wb, nil, nil); err != nil && !errors.Is(err, ErrColumnarLeafMismatch) {
		t.Fatalf("AppendColumnarWideBatch err = %v", err)
	}
	// Replace with columnar wide batch, then append cleanly and flush.
	wb2, keys2 := makeTestWideBatch(specs, 8, false)
	if err := tbl.PutColumnarWideBatch(keys2, wb2, nil, nil); err != nil {
		t.Fatal(err)
	}
	wb3, keys3 := makeTestWideBatch(specs, 8, false)
	for i := range keys3 {
		binary.BigEndian.PutUint64(keys3[i], uint64(100+i))
	}
	if err := tbl.AppendColumnarWideBatch(keys3, wb3, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	var dst columnbatch.Batch
	total := 0
	if err := tbl.ScanColumnarInto([]int{0}, &dst, func(b *columnbatch.Batch) error {
		total += b.Rows
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if total != 16 {
		t.Fatalf("total rows = %d, want 16", total)
	}
}

func TestMaterializeRetirementPreservesAbsorbed(t *testing.T) {
	tbl := openTestColumnarTable(t, nil, Options{
		Durability: DurabilityBufferedVisible,
	})
	for i := range 20 {
		if _, err := tbl.Put([]byte(fmt.Sprintf("k%02d", i)), []byte(`{"v":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	gen := tbl.visibleLogicalViewNoError().generation
	lease, err := tbl.leases.Acquire(gen)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()

	tbl.writer.Lock()
	defer tbl.writer.Unlock()
	st := tbl.state.Load()
	layout, err := storeio.MutableStoreLayout(st.root.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	sentinel := storeio.FreeExtent{Offset: layout.DataStart, Length: uint64(st.root.PageSize), RetiredGeneration: 1}
	tbl.retirementAbsorbed = append(tbl.retirementAbsorbed[:0], sentinel)
	err = tbl.retryRetirementAfterPressureLocked(false)
	if err != nil && !errors.Is(err, storeio.ErrRetiredExtentCapacity) {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(tbl.retirementAbsorbed) == 0 || tbl.retirementAbsorbed[0] != sentinel {
		t.Fatalf("retirementAbsorbed wiped existing extent: %+v", tbl.retirementAbsorbed)
	}
}
