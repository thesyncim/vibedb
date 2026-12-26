package durable

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestWideColumnarFullLifecycleAndReopenVerify(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wide_lifecycle.vjc")
	specs := logColumnarSpecs()
	opts := Options{
		ColumnarCols: specs,
		Durability:   DurabilitySync,
	}

	f := openTestFile(t, path)
	tbl, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	// 1. Put initial rows across two distinct timestamps (old=100, new=500).
	keys, wb := makeLogWideBatch(1200, 100, 1000, "KEEP_NEEDLE")
	for r := 0; r < 600; r++ {
		wb.Cols[0].I64[r] = 100 + int64(r%10)
	}
	for r := 600; r < 1200; r++ {
		wb.Cols[0].I64[r] = 500 + int64(r%10)
	}
	if err := tbl.PutColumnarWideBatch(keys, wb, []int{0}, []int{3, 4}); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	// 2. Seal.
	if _, err := tbl.SealWideColumnar([]int{0}, []int{3, 4}); err != nil {
		t.Fatalf("SealWideColumnar #1: %v", err)
	}

	// 3. Expire rows with ts < 400 (drops 600 rows, keeps 600 rows).
	expStats, err := tbl.ExpireWideColumnarBefore(0, 400, []int{3, 4})
	if err != nil {
		t.Fatalf("ExpireWideColumnarBefore: %v", err)
	}
	if expStats.RowsDropped != 600 || expStats.RowsKept != 600 {
		t.Fatalf("expire stats: dropped=%d kept=%d want 600/600", expStats.RowsDropped, expStats.RowsKept)
	}

	// 4. INSERT new rows, UPDATE one kept row, DELETE one kept row.
	extraKey := make([]byte, 8)
	binary.BigEndian.PutUint64(extraKey, 5000)
	updKey := make([]byte, 8)
	binary.BigEndian.PutUint64(updKey, 1)
	delKey := make([]byte, 8)
	binary.BigEndian.PutUint64(delKey, 2)

	b := columnbatch.GetBatch()
	b.ResetSchema(specs...)
	for i := range 2 {
		b.Cols[0].AppendInt64(900 + int64(i))
		b.Cols[1].AppendInt64(201)
		b.Cols[2].AppendFloat64(1.25)
		b.Cols[3].AppendBytes([]byte("svc-new"))
		b.Cols[4].AppendBytes([]byte("body-new"))
	}
	b.Rows = 2
	err = tbl.PutColumnarBatches([][]byte{updKey, extraKey}, []*columnbatch.Batch{b})
	columnbatch.PutBatch(b)
	if err != nil {
		t.Fatalf("PutColumnarBatches insert+update: %v", err)
	}
	if _, err := tbl.Delete(delKey); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	// 5. Seal again.
	if _, err := tbl.SealWideColumnar([]int{0}, []int{3, 4}); err != nil {
		t.Fatalf("SealWideColumnar #2: %v", err)
	}

	countRows := func(table *Table) int {
		t.Helper()
		snap, err := table.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		defer snap.Close()
		var sc ColumnarRawScanScratch
		total := 0
		if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
			total += v.Rows()
			return nil
		}); err != nil {
			t.Fatalf("ScanColumnarRawStripesInto: %v", err)
		}
		return total
	}
	wantRows := countRows(tbl)
	if wantRows < 600 || wantRows > 602 {
		t.Fatalf("unexpected row count after lifecycle: %d", wantRows)
	}

	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	// Verify file before reopen.
	vf := openTestFile(t, path)
	if report, err := Verify(vf); err != nil || !report.OK() {
		vf.Close()
		t.Fatalf("Verify before reopen: err=%v findings=%+v", err, report.Findings)
	}
	vf.Close()

	// 6. Reopen and Verify.
	rf := openTestFile(t, path)
	if report, err := Verify(rf); err != nil || !report.OK() {
		rf.Close()
		t.Fatalf("Verify on reopen: err=%v findings=%+v", err, report.Findings)
	}
	tbl2, err := Open(rf, Options{ColumnarCols: specs, Durability: DurabilitySync})
	if err != nil {
		rf.Close()
		t.Fatalf("reopen Open: %v", err)
	}
	if got := countRows(tbl2); got != wantRows {
		_ = tbl2.Close()
		_ = rf.Close()
		t.Fatalf("row count after reopen = %d, want %d", got, wantRows)
	}

	// 7. Expire ALL rows -> empty table -> re-insert -> Seal -> Verify.
	if _, err := tbl2.ExpireWideColumnarBefore(0, 10000, []int{3, 4}); err != nil {
		_ = tbl2.Close()
		_ = rf.Close()
		t.Fatalf("ExpireWideColumnarBefore all: %v", err)
	}
	if got := countRows(tbl2); got != 0 {
		_ = tbl2.Close()
		_ = rf.Close()
		t.Fatalf("expected 0 rows after full expire, got %d", got)
	}
	keys2, wb2 := makeLogWideBatch(16, 20000, 3, "AFTER_EXPIRE_ALL")
	if err := tbl2.PutColumnarWideBatch(keys2, wb2, []int{0}, []int{3, 4}); err != nil {
		_ = tbl2.Close()
		_ = rf.Close()
		t.Fatalf("PutColumnarWideBatch after full expire: %v", err)
	}
	if err := tbl2.Close(); err != nil {
		_ = rf.Close()
		t.Fatalf("final Close: %v", err)
	}
	rf.Close()
	vf2 := openTestFile(t, path)
	defer vf2.Close()
	if report, err := Verify(vf2); err != nil || !report.OK() {
		t.Fatalf("Verify after re-insert: err=%v findings=%+v", err, report.Findings)
	}
}

func TestWideColumnarSkipMetaCorruptionAndTruncation(t *testing.T) {
	_, wb := makeLogWideBatch(32, 1000, 5, "CORRUPT_CHECK")
	skip, err := storeio.BuildColumnarWideSkipMetaInto(nil, wb, []int{3, 4}, nil)
	if err != nil {
		t.Fatalf("BuildColumnarWideSkipMetaInto: %v", err)
	}
	if _, err := storeio.OpenWideBlockSkipView(skip, len(wb.Cols)); err != nil {
		t.Fatalf("OpenWideBlockSkipView valid: %v", err)
	}
	for cut := 0; cut < len(skip); cut++ {
		if _, err := storeio.OpenWideBlockSkipView(skip[:cut], len(wb.Cols)); err == nil {
			t.Fatalf("expected truncation error at %d/%d", cut, len(skip))
		}
	}
	for _, pos := range []int{0, 4, 8, len(skip) - 1} {
		corrupt := append([]byte(nil), skip...)
		corrupt[pos] ^= 0x80
		if _, err := storeio.OpenWideBlockSkipView(corrupt, len(wb.Cols)); err == nil {
			t.Fatalf("expected CRC/header error for flip at %d", pos)
		}
	}

	// Corrupt persisted file tail -> Open/Verify must reject.
	path := filepath.Join(t.TempDir(), "corrupt_wide.vjc")
	opts := Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	}
	f := openTestFile(t, path)
	tbl, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	keys, wb2 := makeLogWideBatch(64, 1000, 1, "DISK_CORRUPT")
	if err := tbl.PutColumnarWideBatch(keys, wb2, []int{0}, []int{3, 4}); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	tf, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	fi, err := tf.Stat()
	if err != nil {
		tf.Close()
		t.Fatal(err)
	}
	if err := tf.Truncate(fi.Size() / 2); err != nil {
		tf.Close()
		t.Fatal(err)
	}
	tf.Close()

	rf := openTestFile(t, path)
	defer rf.Close()
	if report, err := Verify(rf); err == nil && report.OK() {
		if bad, oerr := Open(rf, opts); oerr == nil {
			_ = bad.Close()
			t.Fatal("expected error opening or verifying truncated wide columnar file")
		}
	}
}
