package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

func buildColumnarTestBatch(startID, count int) ([][]byte, *columnbatch.Batch) {
	keys := make([][]byte, count)
	b := columnbatch.GetBatch()
	b.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "price", Type: columnbatch.TypeFloat64},
		columnbatch.ColSpec{Name: "active", Type: columnbatch.TypeBool},
		columnbatch.ColSpec{Name: "region", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "note", Type: columnbatch.TypeBytes},
	)
	for i := range count {
		id := startID + i
		keys[i] = []byte(fmt.Sprintf("row:%08d", id))
		b.Cols[0].AppendInt64(int64(id))
		b.Cols[1].AppendInt64(int64((id % 1000) + 1))
		b.Cols[2].AppendFloat64(float64(id) * 0.5)
		b.Cols[3].AppendBool(id%2 == 0)
		b.Cols[4].AppendString(fmt.Sprintf("us-east-%d", id%8))
		b.Cols[5].AppendString(fmt.Sprintf("order-description-payload-%08d", id))
	}
	b.Rows = count
	return keys, b
}

func openTestColumnarFile(t *testing.T, path string) *os.File {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	return f
}

func TestColumnarRoundTripUpdatesDeletesReopenAndVerify(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "columnar.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	// Insert 6000 rows in 3 batches (exceeding MaxBatchRows=4096 and forcing multi-leaf splits).
	var wantSum int64
	for batchIdx := range 3 {
		keys, b := buildColumnarTestBatch(batchIdx*2000, 2000)
		// Reverse order on batch 1 to test unsorted input & duplicates.
		if batchIdx == 1 {
			for i, j := 0, len(keys)-1; i < j; i, j = i+1, j-1 {
				keys[i], keys[j] = keys[j], keys[i]
			}
			// Re-align col 0 & 1 to reversed keys so id matches key.
			b.ResetSchema(
				columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
				columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeInt64},
				columnbatch.ColSpec{Name: "price", Type: columnbatch.TypeFloat64},
				columnbatch.ColSpec{Name: "active", Type: columnbatch.TypeBool},
				columnbatch.ColSpec{Name: "region", Type: columnbatch.TypeBytes},
				columnbatch.ColSpec{Name: "note", Type: columnbatch.TypeBytes},
			)
			for i := range len(keys) {
				id := batchIdx*2000 + (len(keys) - 1 - i)
				b.Cols[0].AppendInt64(int64(id))
				b.Cols[1].AppendInt64(int64((id % 1000) + 1))
				b.Cols[2].AppendFloat64(float64(id) * 0.5)
				b.Cols[3].AppendBool(id%2 == 0)
				b.Cols[4].AppendString(fmt.Sprintf("us-east-%d", id%8))
				b.Cols[5].AppendString(fmt.Sprintf("order-description-payload-%08d", id))
			}
			b.Rows = len(keys)
		}
		if err := col.PutColumnarBatch(keys, b); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatch %d: %v", batchIdx, err)
		}
		columnbatch.PutBatch(b)
	}
	for id := range 6000 {
		wantSum += int64((id % 1000) + 1)
	}

	if got := col.Len(); got != 6000 {
		t.Fatalf("Len()=%d want 6000", got)
	}

	// Projected scan [1] (amount only) + SIMD SumInt64
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var gotSum int64
	var gotRows int
	if err := col.ScanColumnarInto([]int{1}, dst, func(b *columnbatch.Batch) error {
		if len(b.Cols) != 1 || b.Cols[0].Name != "amount" {
			return fmt.Errorf("unexpected projected cols: %d", len(b.Cols))
		}
		s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
		gotSum += s
		gotRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto: %v", err)
	}
	if gotRows != 6000 || gotSum != wantSum {
		t.Fatalf("projected scan got rows=%d sum=%d, want 6000 / %d", gotRows, gotSum, wantSum)
	}

	// Empty projection []int{} (COUNT(*))
	countRows := 0
	if err := col.ScanColumnarInto([]int{}, dst, func(b *columnbatch.Batch) error {
		if len(b.Cols) != 0 {
			return fmt.Errorf("expected 0 cols, got %d", len(b.Cols))
		}
		countRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("COUNT(*) scan: %v", err)
	}
	if countRows != 6000 {
		t.Fatalf("COUNT(*) got %d, want 6000", countRows)
	}

	// Point lookup (hit + miss)
	rowDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(rowDst)
	found, err := col.GetColumnarInto([]byte("row:00004321"), []int{0, 1, 4}, rowDst)
	if err != nil || !found {
		t.Fatalf("GetColumnarInto hit failed: found=%v err=%v", found, err)
	}
	if rowDst.Rows != 1 || rowDst.Cols[0].Int64(0) != 4321 || rowDst.Cols[1].Int64(0) != 322 || string(rowDst.Cols[2].Bytes(0)) != "us-east-1" {
		t.Fatalf("GetColumnarInto value mismatch")
	}
	found, err = col.GetColumnarInto([]byte("row:99999999"), []int{0}, rowDst)
	if err != nil || found {
		t.Fatalf("GetColumnarInto miss failed: found=%v err=%v", found, err)
	}

	// Update existing keys (replace amount with +10000)
	updKeys, updBatch := buildColumnarTestBatch(100, 50)
	for i := range 50 {
		updBatch.Cols[1].I64[i] += 10000
	}
	if err := col.PutColumnarBatch(updKeys, updBatch); err != nil {
		columnbatch.PutBatch(updBatch)
		t.Fatalf("update PutColumnarBatch: %v", err)
	}
	columnbatch.PutBatch(updBatch)
	if col.Len() != 6000 {
		t.Fatalf("Len() after update = %d, want 6000", col.Len())
	}
	wantSum += 50 * 10000

	// Delete 500 keys (ids 5000..5499)
	delKeys := make([][]byte, 500)
	for i := range 500 {
		id := 5000 + i
		delKeys[i] = []byte(fmt.Sprintf("row:%08d", id))
		wantSum -= int64((id % 1000) + 1)
	}
	deleted, err := col.DeleteColumnarKeys(delKeys)
	if err != nil || deleted != 500 {
		t.Fatalf("DeleteColumnarKeys got (%d,%v), want (500,nil)", deleted, err)
	}
	if col.Len() != 5500 {
		t.Fatalf("Len() after delete = %d, want 5500", col.Len())
	}

	// Close & Reopen (crash/restart durability)
	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	// Verify on-disk structure with durable.Verify
	fVerify := openTestColumnarFile(t, path)
	report, err := Verify(fVerify)
	fVerify.Close()
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if len(report.Findings) != 0 {
		t.Fatalf("Verify reported findings: %+v", report.Findings)
	}

	// Reopen and verify exact sum and point lookups
	f2 := openTestColumnarFile(t, path)
	col2, err := Open(f2, Options{Durability: DurabilitySync})
	if err != nil {
		f2.Close()
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		_ = col2.Close()
		_ = f2.Close()
	}()

	if col2.Len() != 5500 {
		t.Fatalf("reopened Len()=%d want 5500", col2.Len())
	}
	gotSum = 0
	gotRows = 0
	if err := col2.ScanColumnarInto([]int{1}, dst, func(b *columnbatch.Batch) error {
		s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
		gotSum += s
		gotRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("reopened ScanColumnarInto: %v", err)
	}
	if gotRows != 5500 || gotSum != wantSum {
		t.Fatalf("reopened scan got rows=%d sum=%d, want 5500 / %d", gotRows, gotSum, wantSum)
	}
	if found, err := col2.GetColumnarInto([]byte("row:00005100"), []int{0}, rowDst); err != nil || found {
		t.Fatalf("deleted key still visible after reopen: found=%v err=%v", found, err)
	}
	if found, err := col2.GetColumnarInto([]byte("row:00000125"), []int{1}, rowDst); err != nil || !found || rowDst.Cols[0].Int64(0) != 126+10000 {
		t.Fatalf("updated key mismatch after reopen: found=%v err=%v", found, err)
	}
}

func TestColumnarSnapshotIsolation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	defer func() {
		_ = col.Close()
		_ = f.Close()
	}()

	keys, b := buildColumnarTestBatch(0, 500)
	if err := col.PutColumnarBatch(keys, b); err != nil {
		columnbatch.PutBatch(b)
		t.Fatalf("PutColumnarBatch: %v", err)
	}
	columnbatch.PutBatch(b)

	// Pin snapshot at generation 1.
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	// Mutate table: update first 100 rows and delete rows 200..399.
	updKeys, updB := buildColumnarTestBatch(0, 100)
	for i := range 100 {
		updB.Cols[1].I64[i] = 999999
	}
	if err := col.PutColumnarBatch(updKeys, updB); err != nil {
		columnbatch.PutBatch(updB)
		t.Fatalf("update: %v", err)
	}
	columnbatch.PutBatch(updB)

	delKeys := make([][]byte, 200)
	for i := range 200 {
		delKeys[i] = []byte(fmt.Sprintf("row:%08d", 200+i))
	}
	if _, err := col.DeleteColumnarKeys(delKeys); err != nil {
		t.Fatalf("delete: %v", err)
	}

	// Snapshot must still observe all 500 original rows with original values.
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	snapRows := 0
	if err := snap.ScanColumnarInto([]int{0, 1}, dst, func(b *columnbatch.Batch) error {
		for r := range b.Rows {
			id := b.Cols[0].Int64(r)
			if b.Cols[1].Int64(r) != (id%1000)+1 {
				return fmt.Errorf("snapshot saw mutated value for id=%d: got %d", id, b.Cols[1].Int64(r))
			}
		}
		snapRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("snap.ScanColumnarInto: %v", err)
	}
	if snapRows != 500 {
		t.Fatalf("snapshot rows=%d want 500", snapRows)
	}

	// Current table must observe 300 rows and updated values.
	curRows := 0
	if err := col.ScanColumnarInto([]int{0}, dst, func(b *columnbatch.Batch) error {
		curRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("col.ScanColumnarInto: %v", err)
	}
	if curRows != 300 {
		t.Fatalf("current rows=%d want 300", curRows)
	}
}

func TestColumnarBitFlipFailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "corrupt.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	keys, b := buildColumnarTestBatch(0, 200)
	if err := col.PutColumnarBatch(keys, b); err != nil {
		columnbatch.PutBatch(b)
		t.Fatalf("PutColumnarBatch: %v", err)
	}
	columnbatch.PutBatch(b)
	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	// Locate a "VCSB" page in the file and flip a bit in its payload.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	idx := bytes.Index(raw, []byte("VCSB"))
	if idx < 0 {
		t.Fatal("could not locate VCSB magic on disk")
	}
	raw[idx+24] ^= 0x80
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	// Verify must fail closed.
	fV := openTestColumnarFile(t, path)
	report, err := Verify(fV)
	fV.Close()
	if err == nil && len(report.Findings) == 0 {
		t.Fatal("expected Verify to report corruption on bit-flipped VCSB page")
	}

	// Reopen & scan must fail closed on page admission.
	f2 := openTestColumnarFile(t, path)
	col2, err := Open(f2, Options{Durability: DurabilitySync})
	if err != nil {
		f2.Close()
		return // Failing on Open is also fail-closed.
	}
	defer func() {
		_ = col2.Close()
		_ = f2.Close()
	}()
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	if err := col2.ScanColumnarInto([]int{0}, dst, func(*columnbatch.Batch) error { return nil }); err == nil {
		t.Fatal("expected ScanColumnarInto to fail closed on bit-flipped VCSB page")
	}
}

func TestColumnarTailReclaim(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reclaim.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	// Insert 40,000 rows so the file comfortably exceeds tailReclaimMinFileBytes (512 KiB)
	// across many 64 KiB VCSB leaves.
	for bIdx := range 20 {
		keys, b := buildColumnarTestBatch(bIdx*2000, 2000)
		if err := col.PutColumnarBatch(keys, b); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatch %d: %v", bIdx, err)
		}
		columnbatch.PutBatch(b)
	}
	infoBefore, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat before: %v", err)
	}

	// Delete 90% of rows (ids 4000..39999) in chunks to trigger inline 25% tailReclaim.
	for chunk := 0; chunk < 18; chunk++ {
		delKeys := make([][]byte, 2000)
		for i := range 2000 {
			delKeys[i] = []byte(fmt.Sprintf("row:%08d", 4000+chunk*2000+i))
		}
		if _, err := col.DeleteColumnarKeys(delKeys); err != nil {
			t.Fatalf("DeleteColumnarKeys chunk %d: %v", chunk, err)
		}
	}
	infoAfter, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat after: %v", err)
	}
	t.Logf("VCSB tailReclaim: before=%d bytes, after=%d bytes (reclaimed=%d bytes)",
		infoBefore.Size(), infoAfter.Size(), infoBefore.Size()-infoAfter.Size())
	if infoAfter.Size() >= infoBefore.Size() {
		t.Fatalf("expected file size to shrink via inline tailReclaim: before=%d after=%d", infoBefore.Size(), infoAfter.Size())
	}

	// Verify surviving 4000 rows after close & reopen.
	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	f2 := openTestColumnarFile(t, path)
	col2, err := Open(f2, Options{Durability: DurabilitySync})
	if err != nil {
		f2.Close()
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		_ = col2.Close()
		_ = f2.Close()
	}()
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	surviving := 0
	if err := col2.ScanColumnarInto([]int{0}, dst, func(b *columnbatch.Batch) error {
		surviving += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto after reclaim: %v", err)
	}
	if surviving != 4000 {
		t.Fatalf("surviving rows=%d want 4000", surviving)
	}
}

func TestColumnarCoexistsWithVCS1FailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "vcs1.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	defer func() {
		_ = col.Close()
		_ = f.Close()
	}()

	// Write a normal VCS1 JSON document.
	if _, err := col.Put([]byte("doc1"), []byte(`{"id":1,"name":"alice"}`)); err != nil {
		t.Fatalf("Put VCS1: %v", err)
	}

	// Attempting columnar scan or put on non-empty VCS1 table must fail closed.
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	if err := col.ScanColumnarInto([]int{0}, dst, func(*columnbatch.Batch) error { return nil }); !errors.Is(err, ErrColumnarLeafMismatch) {
		t.Fatalf("expected ErrColumnarLeafMismatch on VCS1 scan, got %v", err)
	}
	keys, b := buildColumnarTestBatch(0, 4)
	defer columnbatch.PutBatch(b)
	if err := col.PutColumnarBatch(keys, b); !errors.Is(err, ErrColumnarLeafMismatch) {
		t.Fatalf("expected ErrColumnarLeafMismatch on VCS1 put, got %v", err)
	}

	// Ensure VCS1 document is 100% untouched.
	got, ok, err := col.AppendRaw(nil, []byte("doc1"))
	if err != nil || !ok || !bytes.Contains(got, []byte("alice")) {
		t.Fatalf("VCS1 AppendRaw failed: ok=%v err=%v val=%s", ok, err, got)
	}
}

func BenchmarkDirectVCSBVsVCS1ProjectedScanSum(b *testing.B) {
	const totalRows = 20000

	// 1. Build VCSB columnar table on disk
	dirVCSB := b.TempDir()
	pathVCSB := filepath.Join(dirVCSB, "bench_vcsb.vdb")
	fVCSB, err := os.OpenFile(pathVCSB, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	colVCSB, err := Create(fVCSB, Options{Durability: DurabilitySync})
	if err != nil {
		fVCSB.Close()
		b.Fatal(err)
	}
	for start := 0; start < totalRows; start += 4000 {
		keys, batch := buildColumnarTestBatch(start, 4000)
		if err := colVCSB.PutColumnarBatch(keys, batch); err != nil {
			columnbatch.PutBatch(batch)
			b.Fatal(err)
		}
		columnbatch.PutBatch(batch)
	}
	infoVCSB, _ := fVCSB.Stat()
	vcsbBytesPerRow := float64(infoVCSB.Size()) / float64(totalRows)

	// 2. Build VCS1 document table on disk with identical data
	dirVCS1 := b.TempDir()
	pathVCS1 := filepath.Join(dirVCS1, "bench_vcs1.vdb")
	fVCS1, err := os.OpenFile(pathVCS1, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	records := make([]PrimaryBulkRecord, totalRows)
	for id := range totalRows {
		records[id] = PrimaryBulkRecord{
			Key: fmt.Sprintf("row:%08d", id),
			Value: []byte(fmt.Sprintf(
				`{"id":%d,"amount":%d,"price":%.1f,"active":%t,"region":"us-east-%d","note":"order-description-payload-%08d"}`,
				id, (id%1000)+1, float64(id)*0.5, id%2 == 0, id%8, id,
			)),
		}
	}
	if _, err := CreateFromRecords(records, fVCS1, Options{Durability: DurabilitySync}); err != nil {
		fVCS1.Close()
		b.Fatal(err)
	}
	colVCS1, err := Open(fVCS1, Options{Durability: DurabilitySync})
	if err != nil {
		fVCS1.Close()
		b.Fatal(err)
	}
	infoVCS1, _ := fVCS1.Stat()
	vcs1BytesPerRow := float64(infoVCS1.Size()) / float64(totalRows)

	b.Cleanup(func() {
		_ = colVCSB.Close()
		_ = fVCSB.Close()
		_ = colVCS1.Close()
		_ = fVCS1.Close()
	})

	b.Run("DirectVCSB_ProjectedScan_SIMDSum", func(b *testing.B) {
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		proj := []int{1} // amount column only
		// Warm up batch buffers & page cache
		_ = colVCSB.ScanColumnarInto(proj, dst, func(batch *columnbatch.Batch) error { return nil })

		b.ReportAllocs()
		b.ResetTimer()
		var sink int64
		for range b.N {
			var sum int64
			err := colVCSB.ScanColumnarInto(proj, dst, func(batch *columnbatch.Batch) error {
				s, _, _ := columnbatch.SumInt64(&batch.Cols[0], nil)
				sum += s
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			sink = sum
		}
		_ = sink
		b.ReportMetric(vcsbBytesPerRow, "disk_B/row")
	})

	b.Run("VCS1_DocumentScan_JSONDecodeSum", func(b *testing.B) {
		var scratch []byte
		entries := make([]vibejson.IndexEntry, 64)
		amountPtr, err := vibejson.CompilePointer("/amount")
		if err != nil {
			b.Fatal(err)
		}
		// Warm up page cache
		scratch, _ = colVCS1.RangeRawCurrentBuffer(scratch, func(key, value []byte) error { return nil })

		b.ReportAllocs()
		b.ResetTimer()
		var sink int64
		for range b.N {
			var sum int64
			var err error
			scratch, err = colVCS1.RangeRawCurrentBuffer(scratch, func(key, value []byte) error {
				idx, err := vibejson.BuildIndex(value, entries)
				if err != nil {
					return err
				}
				v, ok, err := idx.PointerCompiled(amountPtr)
				if err != nil {
					return err
				}
				if ok {
					if n, okInt := v.Int64(); okInt {
						sum += n
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			sink = sum
		}
		_ = sink
		b.ReportMetric(vcs1BytesPerRow, "disk_B/row")
	})
}

// Ensure storeio import is used for leaf class check in tests.
var _ = storeio.CommonPrimaryLeafColumnar

func TestColumnarCompactOnline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "online_compact.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	defer func() {
		_ = col.Close()
		_ = f.Close()
	}()

	var wantSum int64
	for bIdx := range 5 {
		keys, b := buildColumnarTestBatch(bIdx*2000, 2000)
		if err := col.PutColumnarBatch(keys, b); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatch %d: %v", bIdx, err)
		}
		columnbatch.PutBatch(b)
	}
	for id := range 10000 {
		wantSum += int64((id % 1000) + 1)
	}

	report, err := col.CompactOnline()
	if err != nil {
		t.Fatalf("CompactOnline on VCSB table failed: %v", err)
	}
	if report.Documents != 10000 {
		t.Fatalf("CompactOnline Documents=%d want 10000", report.Documents)
	}

	// Verify all rows and sum after online compaction.
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var gotSum int64
	var gotRows int
	if err := col.ScanColumnarInto([]int{1}, dst, func(b *columnbatch.Batch) error {
		s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
		gotSum += s
		gotRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto after CompactOnline: %v", err)
	}
	if gotRows != 10000 || gotSum != wantSum {
		t.Fatalf("post-compact scan got rows=%d sum=%d, want 10000 / %d", gotRows, gotSum, wantSum)
	}

	// Verify on-disk structure with durable.Verify.
	fVerify := openTestColumnarFile(t, path)
	vReport, err := Verify(fVerify)
	fVerify.Close()
	if err != nil || len(vReport.Findings) != 0 {
		t.Fatalf("Verify after CompactOnline: err=%v findings=%+v", err, vReport.Findings)
	}
}

func TestColumnarDeleteCompressionExpansionSplitsLeaf(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "del_expand.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	defer func() {
		_ = col.Close()
		_ = f.Close()
	}()

	// Pack a single 64 KiB leaf tightly where col 0 is DeltaFOR step=1 (0 bits/row)
	// and col 1 is incompressible random-ish bytes filling almost the entire 64 KiB.
	// Deleting 1 row in the middle breaks step=1 -> delta=2 -> deltaBW jumps from 0 to 1 bit/row
	// (+256 bytes for 2048 rows), pushing the single leaf over 64 KiB.
	const nRows = 4096
	keys := make([][]byte, nRows)
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "seq", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "pad", Type: columnbatch.TypeBytes},
	)
	pad := make([]byte, 16)
	for i := range nRows {
		keys[i] = []byte(fmt.Sprintf("k%06d", i))
		b.Cols[0].AppendInt64(int64(i))
		// Deterministic pseudo-random incompressible bytes.
		x := uint64(i)*6364136223846793005 + 1442695040888963407
		for j := 0; j < len(pad); j++ {
			x = x*6364136223846793005 + 1442695040888963407
			pad[j] = byte(x >> 56)
		}
		b.Cols[1].AppendBytes(pad)
	}
	b.Rows = nRows

	// Find largest prefix <= nRows that fits in a single 64 KiB leaf (within ~100 bytes of 64 KiB).
	var builder storeio.ColumnarPrimaryLeafBuilder
	scratch := make([]byte, storeio.CommonPrimaryLeafMaxExtentBytes)
	fit := columnbatch.GetBatch()
	defer columnbatch.PutBatch(fit)
	lo, hi := 1, nRows
	best := 0
	for lo <= hi {
		mid := lo + (hi-lo)/2
		_ = b.SliceRowsInto(fit, 0, mid)
		_, encErr := storeio.EncodeBestColumnarPrimaryLeaf(scratch, storeio.CommonPrimaryLeafHeader{
			StoreID: [16]byte{1}, Generation: 1, Bucket: 0,
		}, keys[:mid], fit, &builder)
		if encErr == nil {
			best = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	_ = b.SliceRowsInto(fit, 0, best)
	if err := col.PutColumnarBatch(keys[:best], fit); err != nil {
		t.Fatalf("PutColumnarBatch(%d): %v", best, err)
	}

	// Delete a single key in the middle: breaks DeltaFOR step=1, expanding payload past 64 KiB.
	delKey := keys[best/2]
	deleted, err := col.DeleteColumnarKeys([][]byte{delKey})
	if err != nil {
		t.Fatalf("DeleteColumnarKeys failed on compression expansion: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted=%d want 1", deleted)
	}
	if col.Len() != uint64(best-1) {
		t.Fatalf("Len()=%d want %d", col.Len(), best-1)
	}
}

func TestColumnarWideBatchExceedingSingleTxPageLimit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wide_batch.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	defer func() {
		_ = col.Close()
		_ = f.Close()
	}()

	// 3500 rows * ~4 KiB incompressible payload = ~14 MiB (~240 64-KiB leaves) in ONE PutColumnarBatch call.
	const nRows = 3500
	keys := make([][]byte, nRows)
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "blob", Type: columnbatch.TypeBytes},
	)
	buf := make([]byte, 4096)
	for i := range nRows {
		keys[i] = []byte(fmt.Sprintf("w:%08d", i))
		b.Cols[0].AppendInt64(int64(i))
		x := uint64(i+1)*6364136223846793005 + 1442695040888963407
		for j := range buf {
			x = x*6364136223846793005 + 1442695040888963407
			buf[j] = byte(x >> 56)
		}
		b.Cols[1].AppendBytes(buf)
	}
	b.Rows = nRows

	if err := col.PutColumnarBatch(keys, b); err != nil {
		t.Fatalf("PutColumnarBatch wide batch failed: %v", err)
	}
	if col.Len() != nRows {
		t.Fatalf("Len()=%d want %d", col.Len(), nRows)
	}
}

func TestColumnarDeleteAllAndReinsertNewSchema(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reinsert_schema.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	keys, b := buildColumnarTestBatch(0, 500)
	if err := col.PutColumnarBatch(keys, b); err != nil {
		columnbatch.PutBatch(b)
		t.Fatalf("PutColumnarBatch: %v", err)
	}
	columnbatch.PutBatch(b)

	// Delete 100% of keys.
	deleted, err := col.DeleteColumnarKeys(keys)
	if err != nil || deleted != 500 {
		t.Fatalf("DeleteColumnarKeys all: deleted=%d err=%v", deleted, err)
	}
	if col.Len() != 0 {
		t.Fatalf("Len() after delete all = %d, want 0", col.Len())
	}

	// Reinsert with a completely different schema.
	b2 := columnbatch.GetBatch()
	b2.ResetSchema(
		columnbatch.ColSpec{Name: "score", Type: columnbatch.TypeFloat64},
		columnbatch.ColSpec{Name: "flag", Type: columnbatch.TypeBool},
	)
	keys2 := make([][]byte, 10)
	for i := range 10 {
		keys2[i] = []byte(fmt.Sprintf("new:%04d", i))
		b2.Cols[0].AppendFloat64(float64(i) * 1.25)
		b2.Cols[1].AppendBool(i%2 == 1)
	}
	b2.Rows = 10
	if err := col.PutColumnarBatch(keys2, b2); err != nil {
		columnbatch.PutBatch(b2)
		t.Fatalf("PutColumnarBatch new schema: %v", err)
	}
	columnbatch.PutBatch(b2)

	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	fV := openTestColumnarFile(t, path)
	report, err := Verify(fV)
	fV.Close()
	if err != nil || len(report.Findings) != 0 {
		t.Fatalf("Verify after delete-all + new schema: err=%v findings=%+v", err, report.Findings)
	}
}

func TestColumnarConcurrentReadWriteSnapshotRace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "race.vdb")
	f := openTestColumnarFile(t, path)
	col, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	defer func() {
		_ = col.Close()
		_ = f.Close()
	}()

	keys, b := buildColumnarTestBatch(0, 1000)
	if err := col.PutColumnarBatch(keys, b); err != nil {
		columnbatch.PutBatch(b)
		t.Fatalf("seed PutColumnarBatch: %v", err)
	}
	columnbatch.PutBatch(b)

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 8)

	// 2 concurrent scanner goroutines
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := columnbatch.GetBatch()
			defer columnbatch.PutBatch(dst)
			for !stop.Load() {
				if err := col.ScanColumnarInto([]int{0, 1}, dst, func(batch *columnbatch.Batch) error {
					_, _, _ = columnbatch.SumInt64(&batch.Cols[1], nil)
					return nil
				}); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	// 2 concurrent point-lookup + snapshot goroutines
	for g := range 2 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			dst := columnbatch.GetBatch()
			defer columnbatch.PutBatch(dst)
			i := 0
			for !stop.Load() {
				k := []byte(fmt.Sprintf("row:%08d", (worker*100+i)%1500))
				if _, err := col.GetColumnarInto(k, []int{0, 4}, dst); err != nil {
					errCh <- err
					return
				}
				if i%5 == 0 {
					snap, err := col.Snapshot()
					if err != nil {
						errCh <- err
						return
					}
					err = snap.ScanColumnarInto([]int{1}, dst, func(batch *columnbatch.Batch) error {
						return nil
					})
					snap.Close()
					if err != nil {
						errCh <- err
						return
					}
				}
				i++
			}
		}(g)
	}

	// Writer loop: interleaved upserts and deletes
	for round := range 10 {
		uKeys, uBatch := buildColumnarTestBatch(round*100, 150)
		if err := col.PutColumnarBatch(uKeys, uBatch); err != nil {
			columnbatch.PutBatch(uBatch)
			stop.Store(true)
			wg.Wait()
			t.Fatalf("round %d PutColumnarBatch: %v", round, err)
		}
		columnbatch.PutBatch(uBatch)

		dKeys := make([][]byte, 50)
		for i := range 50 {
			dKeys[i] = []byte(fmt.Sprintf("row:%08d", round*50+i))
		}
		if _, err := col.DeleteColumnarKeys(dKeys); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("round %d DeleteColumnarKeys: %v", round, err)
		}
	}

	stop.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent reader error: %v", err)
	}
}

func makeMacroColumnarKey(group, row int) []byte {
	key := bytes.Repeat([]byte{'p'}, 128)
	key[0] = byte('a' + (group/26)%26)
	key[1] = byte('a' + group%26)
	key[len(key)-1] = byte('0' + row)
	return key
}

func buildMacroColumnarBatch(startGroup, groupCount, rowsPerGroup int, payloadBytes int) ([][]byte, *columnbatch.Batch) {
	total := groupCount * rowsPerGroup
	keys := make([][]byte, 0, total)
	b := columnbatch.GetBatch()
	b.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "payload", Type: columnbatch.TypeBytes},
	)
	// Use incompressible pseudo-random bytes per row so each row occupies a
	// dedicated leaf (~1 row per 48 KiB leaf) and 540 leaves reliably exceed
	// the 16-anchor-page boundary with 128-byte fences.
	buf := make([]byte, payloadBytes)
	for g := range groupCount {
		group := startGroup + g
		for r := range rowsPerGroup {
			id := group*rowsPerGroup + r
			keys = append(keys, makeMacroColumnarKey(group, r))
			b.Cols[0].AppendInt64(int64(id))
			b.Cols[1].AppendInt64(int64(id%1000 + 1))
			x := uint64(id)*2654435761 + 17
			for i := range buf {
				x = x*6364136223846793005 + 1442695040888963407
				buf[i] = byte(x >> 56)
			}
			b.Cols[2].AppendBytes(buf)
		}
	}
	b.Rows = total
	return keys, b
}

func TestColumnarMultiTabletMacroSplit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "macro_columnar.vdb")
	f := openTestColumnarFile(t, path)
	opts := Options{
		Durability:    DurabilityAsyncVisible,
		ResidentBytes: 128 << 20,
		MaxKeyBytes:   256,
	}
	col, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const (
		totalGroups  = 180
		rowsPerGroup = 3
		totalRows    = totalGroups * rowsPerGroup // 540 leaves > ~432 anchor limit
		payloadBytes = 36 << 10                   // 1 row per 48 KiB leaf
		batchGroups  = 20
	)

	// Seed the first 60 groups (180 rows) and pin a pre-split snapshot.
	var preSplitSnap *Snapshot
	var preSplitSum int64
	var wantSum int64
	allKeys := make([][]byte, 0, totalRows)

	for startGroup := 0; startGroup < totalGroups; startGroup += batchGroups {
		count := min(batchGroups, totalGroups-startGroup)
		keys, b := buildMacroColumnarBatch(startGroup, count, rowsPerGroup, payloadBytes)
		if err := col.PutColumnarBatch(keys, b); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatch groups [%d,%d): %v", startGroup, startGroup+count, err)
		}
		for i := range len(keys) {
			id := int64(startGroup*rowsPerGroup + i)
			wantSum += id%1000 + 1
		}
		allKeys = append(allKeys, keys...)
		columnbatch.PutBatch(b)

		if startGroup+count == 60 {
			preSplitSum = wantSum
			preSplitSnap, err = col.Snapshot()
			if err != nil {
				t.Fatalf("Snapshot pre-split: %v", err)
			}
		}
	}

	stats := col.Stats()
	if stats.PrimaryMacroSplits == 0 {
		t.Fatalf("expected PrimaryMacroSplits > 0, got 0 (required=%d)", stats.PrimaryMacroSplitRequired)
	}
	if stats.PrimaryMacroSplitRequired != 0 {
		t.Fatalf("expected PrimaryMacroSplitRequired == 0, got %d", stats.PrimaryMacroSplitRequired)
	}

	// Verify resident router spans >= 2 distinct tablets.
	router := col.primaryRouter.Load()
	if router == nil {
		t.Fatal("nil primaryRouter after macro-split")
	}
	tablets := make(map[uint32]int)
	for rank := range router.Len() {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			t.Fatalf("RouteAtRank(%d) failed", rank)
		}
		tid, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
		if !ok {
			t.Fatalf("invalid bucket %d", route.Bucket)
		}
		tablets[tid]++
	}
	if len(tablets) < 2 {
		t.Fatalf("expected >= 2 tablets after macro-split, got %d (%v)", len(tablets), tablets)
	}
	t.Logf("VCSB macro-split: %d tablets (%v), macroSplits=%d", len(tablets), tablets, stats.PrimaryMacroSplits)

	// Verify snapshot isolation: pre-split snapshot must still observe exact 180 rows & sum.
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var snapRows int
	var snapSum int64
	if err := preSplitSnap.ScanColumnarInto([]int{1}, dst, func(b *columnbatch.Batch) error {
		s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
		snapSum += s
		snapRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("preSplitSnap.ScanColumnarInto: %v", err)
	}
	if snapRows != 60*rowsPerGroup || snapSum != preSplitSum {
		t.Fatalf("pre-split snapshot got rows=%d sum=%d, want %d / %d", snapRows, snapSum, 60*rowsPerGroup, preSplitSum)
	}
	if err := preSplitSnap.Close(); err != nil {
		t.Fatalf("preSplitSnap.Close: %v", err)
	}

	// Verify exact Len(), sorted projected scan, and SIMD sum across all tablets.
	if col.Len() != totalRows {
		t.Fatalf("Len()=%d want %d", col.Len(), totalRows)
	}
	verifyScan := func(label string, c *Table, wantRows int, expectSum int64) {
		t.Helper()
		var gotRows int
		var gotSum int64
		prevID := int64(-1)
		if err := c.ScanColumnarInto([]int{0, 1}, dst, func(b *columnbatch.Batch) error {
			for r := range b.Rows {
				id := b.Cols[0].Int64(r)
				if id <= prevID {
					return fmt.Errorf("%s: out-of-order id %d after %d", label, id, prevID)
				}
				prevID = id
			}
			s, _, _ := columnbatch.SumInt64(&b.Cols[1], nil)
			gotSum += s
			gotRows += b.Rows
			return nil
		}); err != nil {
			t.Fatalf("%s ScanColumnarInto: %v", label, err)
		}
		if gotRows != wantRows || gotSum != expectSum {
			t.Fatalf("%s scan got rows=%d sum=%d, want %d / %d", label, gotRows, gotSum, wantRows, expectSum)
		}
	}
	verifyScan("post-macro-split", col, totalRows, wantSum)

	// Verify FindKey (GetColumnarInto) across tablet boundaries (first, middle, last, miss).
	rowDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(rowDst)
	for _, probeIdx := range []int{0, 1, totalRows/2 - 1, totalRows / 2, totalRows - 2, totalRows - 1} {
		found, err := col.GetColumnarInto(allKeys[probeIdx], []int{0, 1}, rowDst)
		if err != nil || !found {
			t.Fatalf("GetColumnarInto(%d): found=%v err=%v", probeIdx, found, err)
		}
		if rowDst.Rows != 1 || rowDst.Cols[0].Int64(0) != int64(probeIdx) || rowDst.Cols[1].Int64(0) != int64(probeIdx%1000+1) {
			t.Fatalf("GetColumnarInto(%d) value mismatch: id=%d amt=%d", probeIdx, rowDst.Cols[0].Int64(0), rowDst.Cols[1].Int64(0))
		}
	}
	if found, err := col.GetColumnarInto([]byte("zzz-missing-key"), []int{0}, rowDst); err != nil || found {
		t.Fatalf("GetColumnarInto miss: found=%v err=%v", found, err)
	}

	// Verify CompactOnline on the multi-tablet VCSB table.
	if _, err := col.CompactOnline(); err != nil {
		t.Fatalf("CompactOnline multi-tablet: %v", err)
	}
	verifyScan("post-compact-online", col, totalRows, wantSum)

	// Verify DeleteColumnarKeys across all tablets + inline tailReclaim.
	infoBeforeDelete, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat before delete: %v", err)
	}
	delCount := (totalRows * 3) / 4
	delKeys := allKeys[:delCount]
	for i := range delCount {
		wantSum -= int64(i%1000 + 1)
	}
	deleted, err := col.DeleteColumnarKeys(delKeys)
	if err != nil || deleted != delCount {
		t.Fatalf("DeleteColumnarKeys across tablets: deleted=%d err=%v, want %d", deleted, err, delCount)
	}
	remaining := totalRows - delCount
	if col.Len() != uint64(remaining) {
		t.Fatalf("Len() after cross-tablet delete = %d, want %d", col.Len(), remaining)
	}
	verifyScan("post-delete", col, remaining, wantSum)
	if found, err := col.GetColumnarInto(allKeys[0], []int{0}, rowDst); err != nil || found {
		t.Fatalf("deleted key 0 still found: found=%v err=%v", found, err)
	}
	if found, err := col.GetColumnarInto(allKeys[totalRows-1], []int{0}, rowDst); err != nil || !found || rowDst.Cols[0].Int64(0) != int64(totalRows-1) {
		t.Fatalf("surviving key %d lookup failed: found=%v err=%v", totalRows-1, found, err)
	}
	infoAfterDelete, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat after delete: %v", err)
	}
	t.Logf("VCSB multi-tablet delete: size before=%d after=%d", infoBeforeDelete.Size(), infoAfterDelete.Size())

	// Flush, Close, Verify, and Reopen!
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	fV := openTestColumnarFile(t, path)
	report, err := Verify(fV)
	fV.Close()
	if err != nil || !report.OK() {
		t.Fatalf("Verify after multi-tablet macro-split: err=%v findings=%+v", err, report.Findings)
	}
	if report.Documents != remaining {
		t.Fatalf("Verify documents=%d want %d", report.Documents, remaining)
	}

	f2 := openTestColumnarFile(t, path)
	col2, err := Open(f2, opts)
	if err != nil {
		f2.Close()
		t.Fatalf("Open after multi-tablet macro-split: %v", err)
	}
	defer func() {
		_ = col2.Close()
		_ = f2.Close()
	}()
	if col2.Len() != uint64(remaining) {
		t.Fatalf("reopened Len()=%d want %d", col2.Len(), remaining)
	}
	verifyScan("reopened-multi-tablet", col2, remaining, wantSum)
}

func TestColumnarSalvageCatalogLossAndCorruptLeaf(t *testing.T) {
	createSource := func(t *testing.T, totalRows int) (*os.File, int64) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "src.vdb")
		f := openTestColumnarFile(t, path)
		col, err := Create(f, Options{Durability: DurabilitySync})
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		var sum int64
		for start := 0; start < totalRows; start += 1000 {
			n := min(1000, totalRows-start)
			keys, b := buildColumnarTestBatch(start, n)
			if err := col.PutColumnarBatch(keys, b); err != nil {
				columnbatch.PutBatch(b)
				t.Fatalf("PutColumnarBatch: %v", err)
			}
			columnbatch.PutBatch(b)
			for i := range n {
				id := start + i
				sum += int64((id % 1000) + 1)
			}
		}
		if err := col.Close(); err != nil {
			f.Close()
			t.Fatalf("Close: %v", err)
		}
		return f, sum
	}

	t.Run("CatalogLossExactRecovery", func(t *testing.T) {
		const totalRows = 4000
		src, wantSum := createSource(t, totalRows)
		defer src.Close()

		// Destroy all catalog and tablet-route pages.
		catalog := verifyScanFile(t, src, storeio.PagePrimaryCatalog)
		tablets := verifyScanFile(t, src, storeio.PageTabletRoute)
		if len(catalog) == 0 || len(tablets) == 0 {
			t.Fatalf("expected catalog & tablet pages, got %d / %d", len(catalog), len(tablets))
		}
		for _, ref := range catalog {
			verifyBreakChecksum(t, src, ref)
		}
		for _, ref := range tablets {
			verifyBreakChecksum(t, src, ref)
		}
		if col, err := Open(src, Options{}); err == nil {
			_ = col.Close()
			t.Fatal("Open accepted VCSB store with destroyed catalog")
		}

		outPath := filepath.Join(t.TempDir(), "salvaged.vdb")
		out, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()

		report, err := Salvage(src, out, Options{})
		if err != nil {
			t.Fatalf("Salvage: %v", err)
		}
		if report.Documents != totalRows {
			t.Fatalf("Salvage recovered %d docs, want %d", report.Documents, totalRows)
		}
		if report.BucketsKept == 0 || report.OutputFileEnd == 0 {
			t.Fatalf("unexpected Salvage report: %+v", report)
		}

		vReport, err := Verify(out)
		if err != nil || !vReport.OK() {
			t.Fatalf("Verify salvaged VCSB store: err=%v findings=%+v", err, vReport.Findings)
		}

		col, err := Open(out, Options{})
		if err != nil {
			t.Fatalf("Open salvaged VCSB store: %v", err)
		}
		defer col.Close()
		if col.Len() != totalRows {
			t.Fatalf("salvaged Len()=%d want %d", col.Len(), totalRows)
		}
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		var gotRows int
		var gotSum int64
		if err := col.ScanColumnarInto([]int{1}, dst, func(b *columnbatch.Batch) error {
			s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
			gotSum += s
			gotRows += b.Rows
			return nil
		}); err != nil {
			t.Fatalf("salvaged ScanColumnarInto: %v", err)
		}
		if gotRows != totalRows || gotSum != wantSum {
			t.Fatalf("salvaged scan got rows=%d sum=%d, want %d / %d", gotRows, gotSum, totalRows, wantSum)
		}
	})

	t.Run("CorruptLeafFailClosed", func(t *testing.T) {
		const totalRows = 12000
		src, _ := createSource(t, totalRows)
		defer src.Close()

		// Find all live VCSB leaves on disk grouped by distinct LogicalID.
		leaves := verifyScanFile(t, src, storeio.PagePrimaryLeaf)
		byLogical := make(map[uint64][]storeio.PageRef)
		var logicalOrder []uint64
		for _, ref := range leaves {
			page := make([]byte, ref.Length)
			if _, err := src.ReadAt(page, int64(ref.Offset)); err != nil {
				t.Fatal(err)
			}
			if storeio.PrimaryLeafClass(page) == storeio.CommonPrimaryLeafColumnar {
				if _, exists := byLogical[ref.LogicalID]; !exists {
					logicalOrder = append(logicalOrder, ref.LogicalID)
				}
				byLogical[ref.LogicalID] = append(byLogical[ref.LogicalID], ref)
			}
		}
		if len(logicalOrder) < 3 {
			t.Fatalf("expected >= 3 distinct VCSB leaf buckets, got %d", len(logicalOrder))
		}
		// Corrupt bucket 1 via checksum break (all generations of that bucket).
		victimChecksum := logicalOrder[1]
		for _, ref := range byLogical[victimChecksum] {
			verifyBreakChecksum(t, src, ref)
		}
		// Corrupt bucket 2 via payload bit-flip + page reseal (OpenPage succeeds,
		// OpenColumnarPrimaryLeaf must reject fail-closed on stripe CRC32C).
		victimPayload := logicalOrder[2]
		for _, ref := range byLogical[victimPayload] {
			page := make([]byte, ref.Length)
			if _, err := src.ReadAt(page, int64(ref.Offset)); err != nil {
				t.Fatal(err)
			}
			// Flip a byte inside the embedded columnar stripe payload and reseal page.
			page[storeio.PageHeaderSize+40] ^= 0x80
			if _, err := storeio.SealPage(page); err != nil {
				t.Fatalf("SealPage: %v", err)
			}
			if _, err := src.WriteAt(page, int64(ref.Offset)); err != nil {
				t.Fatal(err)
			}
		}
		// Destroy catalog as well to force pure leaf-scan salvage.
		for _, ref := range verifyScanFile(t, src, storeio.PagePrimaryCatalog) {
			verifyBreakChecksum(t, src, ref)
		}

		outPath := filepath.Join(t.TempDir(), "salvaged_partial.vdb")
		out, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()

		report, err := Salvage(src, out, Options{})
		if err != nil {
			t.Fatalf("Salvage with corrupt leaves: %v", err)
		}
		if report.Documents <= 0 || report.Documents >= totalRows {
			t.Fatalf("expected partial salvage 0 < docs < %d, got %+v", totalRows, report)
		}
		if report.BucketsKept != len(logicalOrder)-2 {
			t.Fatalf("BucketsKept=%d want %d (2 corrupted buckets rejected)", report.BucketsKept, len(logicalOrder)-2)
		}

		vReport, err := Verify(out)
		if err != nil || !vReport.OK() {
			t.Fatalf("Verify partial salvaged store: err=%v findings=%+v", err, vReport.Findings)
		}

		col, err := Open(out, Options{})
		if err != nil {
			t.Fatalf("Open partial salvaged store: %v", err)
		}
		defer col.Close()
		if col.Len() != uint64(report.Documents) {
			t.Fatalf("salvaged Len()=%d want %d", col.Len(), report.Documents)
		}
		// Every surviving row must decode cleanly with exact expected column values.
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		var scanned int
		if err := col.ScanColumnarInto([]int{0, 1, 4}, dst, func(b *columnbatch.Batch) error {
			for r := range b.Rows {
				id := b.Cols[0].Int64(r)
				if b.Cols[1].Int64(r) != (id%1000)+1 {
					return fmt.Errorf("corrupt amount for id=%d: got %d", id, b.Cols[1].Int64(r))
				}
				wantRegion := fmt.Sprintf("us-east-%d", id%8)
				if string(b.Cols[2].Bytes(r)) != wantRegion {
					return fmt.Errorf("corrupt region for id=%d: got %q want %q", id, b.Cols[2].Bytes(r), wantRegion)
				}
			}
			scanned += b.Rows
			return nil
		}); err != nil {
			t.Fatalf("salvaged ScanColumnarInto: %v", err)
		}
		if scanned != report.Documents {
			t.Fatalf("scanned=%d want %d", scanned, report.Documents)
		}
	})

	t.Run("MultiTabletOverlappingGenerationsNewerWins", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "src_macro_salvage.vdb")
		f := openTestColumnarFile(t, path)
		opts := Options{
			Durability:    DurabilityAsyncVisible,
			ResidentBytes: 64 << 20,
			MaxKeyBytes:   256,
		}
		col, err := Create(f, opts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		const (
			totalGroups  = 160
			rowsPerGroup = 3
			totalRows    = totalGroups * rowsPerGroup
			payloadBytes = 36 << 10
		)
		// Seed initial rows, then pin a snapshot so pre-split tablet-0 leaves
		// are retained on disk (not overwritten by reuse) across the macro-split
		// and subsequent update.
		seedKeys, seedB := buildMacroColumnarBatch(0, 80, rowsPerGroup, payloadBytes)
		err = col.PutColumnarBatch(seedKeys, seedB)
		columnbatch.PutBatch(seedB)
		if err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("PutColumnarBatch seed: %v", err)
		}
		pinSnap, err := col.Snapshot()
		if err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("Snapshot: %v", err)
		}
		restKeys, restB := buildMacroColumnarBatch(80, totalGroups-80, rowsPerGroup, payloadBytes)
		err = col.PutColumnarBatch(restKeys, restB)
		columnbatch.PutBatch(restB)
		if err != nil {
			_ = pinSnap.Close()
			_ = col.Close()
			f.Close()
			t.Fatalf("PutColumnarBatch rest: %v", err)
		}
		allKeys := append(seedKeys, restKeys...)
		if col.Stats().PrimaryMacroSplits == 0 {
			_ = pinSnap.Close()
			_ = col.Close()
			f.Close()
			t.Fatalf("expected macro-split before salvage")
		}
		// Update a key that was in the pre-split seed and relocated into tablet 1
		// (or updated in place) with a distinct sentinel amount so Salvage sees
		// both the older generation and the newer generation on disk.
		updatedIdx := 79*rowsPerGroup + 2
		updBatch := columnbatch.GetBatch()
		updBatch.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "payload", Type: columnbatch.TypeBytes},
		)
		updBatch.Cols[0].AppendInt64(int64(updatedIdx))
		updBatch.Cols[1].AppendInt64(999_999)
		updBatch.Cols[2].AppendBytes([]byte("updated-in-new-tablet"))
		updBatch.Rows = 1
		err = col.PutColumnarBatch([][]byte{allKeys[updatedIdx]}, updBatch)
		columnbatch.PutBatch(updBatch)
		if err != nil {
			_ = pinSnap.Close()
			_ = col.Close()
			f.Close()
			t.Fatalf("PutColumnarBatch update: %v", err)
		}
		if err := col.Flush(); err != nil {
			_ = pinSnap.Close()
			_ = col.Close()
			f.Close()
			t.Fatalf("Flush: %v", err)
		}
		if err := pinSnap.Close(); err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("pinSnap.Close: %v", err)
		}
		if err := col.Close(); err != nil {
			f.Close()
			t.Fatalf("Close: %v", err)
		}
		defer f.Close()

		// Destroy catalog and tablet roots to force pure leaf-scan salvage.
		for _, ref := range verifyScanFile(t, f, storeio.PagePrimaryCatalog) {
			verifyBreakChecksum(t, f, ref)
		}
		for _, ref := range verifyScanFile(t, f, storeio.PageTabletRoute) {
			verifyBreakChecksum(t, f, ref)
		}

		outPath := filepath.Join(t.TempDir(), "salvaged_macro.vdb")
		out, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()

		report, err := Salvage(f, out, opts)
		if err != nil {
			t.Fatalf("Salvage multi-tablet: %v", err)
		}
		if report.Documents != totalRows {
			t.Fatalf("Salvage Documents=%d want %d", report.Documents, totalRows)
		}
		if report.DuplicateSkipped == 0 {
			t.Fatalf("expected DuplicateSkipped > 0 across retired+relocated split leaves, got 0")
		}
		vReport, err := Verify(out)
		if err != nil || !vReport.OK() {
			t.Fatalf("Verify salvaged multi-tablet store: err=%v findings=%+v", err, vReport.Findings)
		}
		salvaged, err := Open(out, opts)
		if err != nil {
			t.Fatalf("Open salvaged multi-tablet store: %v", err)
		}
		defer salvaged.Close()
		rowDst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(rowDst)
		found, err := salvaged.GetColumnarInto(allKeys[updatedIdx], []int{0, 1}, rowDst)
		if err != nil || !found {
			t.Fatalf("GetColumnarInto updated key: found=%v err=%v", found, err)
		}
		if rowDst.Cols[1].Int64(0) != 999_999 {
			t.Fatalf("Salvage did not preserve newer generation value: got %d want 999999", rowDst.Cols[1].Int64(0))
		}
	})
}

func TestColumnarMacroSplitBoundedTransactionAndSingleMassiveBatch(t *testing.T) {
	tightOpts := Options{
		Durability:        DurabilityAsyncVisible,
		ResidentBytes:     16 << 20,
		MaxDocumentBytes:  16 << 10,
		MaxBatchDocuments: 8,
		BufferCount:       256,
		MaxKeyBytes:       256,
	}

	t.Run("MacroSplitWithTightTransactionBudget", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "macro_tight_tx.vdb")
		f := openTestColumnarFile(t, path)
		col, err := Create(f, tightOpts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		defer func() {
			_ = col.Close()
			_ = f.Close()
		}()
		t.Logf("maxTransactionPages=%d MaxRetiredExtents=%d", col.options.maxTransactionPages, col.options.MaxRetiredExtents)

		const (
			totalGroups  = 180
			rowsPerGroup = 3
			totalRows    = totalGroups * rowsPerGroup
			payloadBytes = 36 << 10
			batchGroups  = 20
		)
		for startGroup := 0; startGroup < totalGroups; startGroup += batchGroups {
			count := min(batchGroups, totalGroups-startGroup)
			keys, b := buildMacroColumnarBatch(startGroup, count, rowsPerGroup, payloadBytes)
			err := col.PutColumnarBatch(keys, b)
			columnbatch.PutBatch(b)
			if err != nil {
				t.Fatalf("PutColumnarBatch groups [%d,%d): %v", startGroup, startGroup+count, err)
			}
		}
		if col.Len() != totalRows {
			t.Fatalf("Len()=%d want %d", col.Len(), totalRows)
		}
		if col.Stats().PrimaryMacroSplits == 0 {
			t.Fatalf("expected PrimaryMacroSplits > 0")
		}
	})

	t.Run("SingleMassiveBatchExceedingOneTabletAndTxLimit", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "single_massive_batch.vdb")
		f := openTestColumnarFile(t, path)
		col, err := Create(f, tightOpts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		defer func() {
			_ = col.Close()
			_ = f.Close()
		}()

		const (
			totalGroups  = 180
			rowsPerGroup = 3
			totalRows    = totalGroups * rowsPerGroup
			payloadBytes = 36 << 10
		)
		keys, b := buildMacroColumnarBatch(0, totalGroups, rowsPerGroup, payloadBytes)
		err = col.PutColumnarBatch(keys, b)
		columnbatch.PutBatch(b)
		if err != nil {
			t.Fatalf("single massive PutColumnarBatch (%d rows): %v", totalRows, err)
		}
		if col.Len() != totalRows {
			t.Fatalf("Len()=%d want %d", col.Len(), totalRows)
		}
		if col.Stats().PrimaryMacroSplits == 0 {
			t.Fatalf("expected PrimaryMacroSplits > 0")
		}
	})
}

func TestFileColumnarBulkBatchesAppendReopenVerify(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bulk_append.vdb")
	f := openTestColumnarFile(t, path)
	opts := Options{
		Durability:        DurabilitySync,
		ResidentBytes:     32 << 20,
		MaxDocumentBytes:  16 << 10,
		MaxBatchDocuments: 64,
		MaxKeyBytes:       256,
	}
	col, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const (
		totalRows = 20000
		chunkRows = 4000
	)
	for start := 0; start < totalRows; start += chunkRows {
		end := min(start+chunkRows, totalRows)
		var keys [][]byte
		var batches []*columnbatch.Batch
		for sub := start; sub < end; sub += 1000 {
			n := min(1000, end-sub)
			k, b := buildColumnarTestBatch(sub, n)
			keys = append(keys, k...)
			batches = append(batches, b)
		}
		// Verify append-only ContainsAnyColumnarKey returns false before insert.
		dupKey, found, cerr := col.ContainsAnyColumnarKey(keys)
		if cerr != nil {
			t.Fatalf("ContainsAnyColumnarKey before [%d,%d): %v", start, end, cerr)
		}
		if found {
			t.Fatalf("ContainsAnyColumnarKey unexpectedly found %q before insert", dupKey)
		}
		putErr := col.PutColumnarBatches(keys, batches)
		for _, b := range batches {
			columnbatch.PutBatch(b)
		}
		if putErr != nil {
			t.Fatalf("PutColumnarBatches [%d,%d): %v", start, end, putErr)
		}
		// Verify ContainsAnyColumnarKey detects existing key after insert.
		probeKeys := [][]byte{keys[len(keys)/2]}
		gotDup, gotFound, cerr := col.ContainsAnyColumnarKey(probeKeys)
		if cerr != nil || !gotFound || !bytes.Equal(gotDup, probeKeys[0]) {
			t.Fatalf("ContainsAnyColumnarKey existing = (%q, %v, %v), want (%q, true, nil)", gotDup, gotFound, cerr, probeKeys[0])
		}
	}
	if col.Len() != totalRows {
		t.Fatalf("Len() = %d, want %d", col.Len(), totalRows)
	}

	// Verify ScanColumnarParallel across 1, 2, 4, 8 workers matches exact row count & sum.
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	var wantSum int64
	for i := 0; i < totalRows; i++ {
		wantSum += int64(i)
	}
	for _, workers := range []int{1, 2, 4, 8} {
		var rowsSeen atomic.Int64
		var idSum atomic.Int64
		if err := snap.ScanColumnarParallel(workers, []int{0}, func(_ int, b *columnbatch.Batch) error {
			rowsSeen.Add(int64(b.Rows))
			var local int64
			for i := 0; i < b.Rows; i++ {
				local += b.Cols[0].I64[i]
			}
			idSum.Add(local)
			return nil
		}); err != nil {
			t.Fatalf("ScanColumnarParallel(workers=%d): %v", workers, err)
		}
		if rowsSeen.Load() != totalRows || idSum.Load() != wantSum {
			t.Fatalf("ScanColumnarParallel(workers=%d): rows=%d sum=%d, want rows=%d sum=%d",
				workers, rowsSeen.Load(), idSum.Load(), totalRows, wantSum)
		}
	}
	// Verify error propagation in ScanColumnarParallel.
	sentinel := errors.New("stop-parallel")
	if err := snap.ScanColumnarParallel(4, []int{0}, func(_ int, _ *columnbatch.Batch) error {
		return sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("ScanColumnarParallel error = %v, want %v", err, sentinel)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}

	// Update + delete + verify Len() accuracy and Verify() after reopen.
	updKeys, updBatch := buildColumnarTestBatch(100, 10)
	if err := col.PutColumnarBatch(updKeys, updBatch); err != nil {
		columnbatch.PutBatch(updBatch)
		t.Fatalf("PutColumnarBatch update: %v", err)
	}
	columnbatch.PutBatch(updBatch)
	if col.Len() != totalRows {
		t.Fatalf("Len() after update = %d, want %d", col.Len(), totalRows)
	}
	delKeys := [][]byte{updKeys[0], updKeys[5], updKeys[9]}
	deleted, err := col.DeleteColumnarKeys(delKeys)
	if err != nil || deleted != 3 {
		t.Fatalf("DeleteColumnarKeys = (%d, %v), want (3, nil)", deleted, err)
	}
	if col.Len() != totalRows-3 {
		t.Fatalf("Len() after delete = %d, want %d", col.Len(), totalRows-3)
	}
	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("f.Close: %v", err)
	}

	// Reopen and Verify().
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("reopen file: %v", err)
	}
	defer f2.Close()
	col2, err := Open(f2, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer col2.Close()
	if col2.Len() != totalRows-3 {
		t.Fatalf("reopened Len() = %d, want %d", col2.Len(), totalRows-3)
	}
	if _, err := Verify(f2); err != nil {
		t.Fatalf("Verify after reopen: %v", err)
	}
}

func BenchmarkColumnarTabletRewrite(b *testing.B) {
	for _, rows := range []int{50, 1024} {
		b.Run(fmt.Sprint(rows), func(b *testing.B) {
			f, err := os.CreateTemp(b.TempDir(), "tablet")
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()
			table, err := Create(f, Options{Durability: DurabilitySync})
			if err != nil {
				b.Fatal(err)
			}
			defer table.Close()
			keys, initial := buildColumnarTestBatch(0, rows)
			defer columnbatch.PutBatch(initial)
			_, other := buildColumnarTestBatch(1, rows)
			defer columnbatch.PutBatch(other)
			batches := [2]*columnbatch.Batch{other, initial}
			for _, batch := range batches {
				if err := table.PutColumnarBatch(keys, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if err := table.PutColumnarBatch(keys, batches[i&1]); err != nil {
					b.Fatal(err)
				}
				i++
			}
		})
	}
}

func TestColumnarRewriteLifetime(t *testing.T) {
	w := new(columnarRewrite)
	borrowed := []byte("caller")
	w.decoded = [][]byte{borrowed, borrowed}
	w.decoded = w.decoded[:1]
	output := w.outputKeys(2)
	output[:2][1] = borrowed
	w.arena = make([]byte, 3*storeio.CommonPrimaryLeafMaxExtentBytes)
	a := w.stage(borrowed)
	b := w.stage(w.arena)
	c := w.stage([]byte("next"))
	borrowed[0] = 'C'
	w.arena[0] = 1
	if string(a) != "caller" || b[0] != 0 || string(c) != "next" || cap(a) != len(a) {
		t.Fatal("staged images alias input or other images")
	}
	w.reset()
	if w.arena != nil || len(w.staged) != 0 || cap(w.staged) > storeio.CommonPrimaryLeafMaxExtentBytes {
		t.Fatal("oversized scratch retained")
	}
	for _, keys := range [][][]byte{w.decoded, w.output} {
		for _, key := range keys[:cap(keys)] {
			if key != nil {
				t.Fatal("retained borrowed key")
			}
		}
	}
}

func TestColumnarRewriteFenceArenaAndBounds(t *testing.T) {
	w := new(columnarRewrite)
	f1, err := w.fence([]byte("aaa"), []byte("aab"))
	if err != nil {
		t.Fatal(err)
	}
	f2, err := w.fence([]byte("aab"), []byte("bbb"))
	if err != nil {
		t.Fatal(err)
	}
	if string(f1) != "aab" || string(f2) != "b" || cap(f1) != len(f1) || cap(f2) != len(f2) {
		t.Fatalf("unexpected fences: f1=%q(cap=%d) f2=%q(cap=%d)", f1, cap(f1), f2, cap(f2))
	}
	// Overflowing remaining arena space falls back without invalidating f1/f2.
	w.fences = w.fences[:cap(w.fences)-1]
	f3, err := w.fence([]byte("bbc"), []byte("bbd"))
	if err != nil {
		t.Fatal(err)
	}
	if string(f1) != "aab" || string(f2) != "b" || string(f3) != "bbd" {
		t.Fatalf("fence arena fallback corrupted earlier fences: f1=%q f2=%q f3=%q", f1, f2, f3)
	}
	// rangesFor clears prior entries and reset drops oversized slice.
	r := w.rangesFor(3)
	r[2] = columnarLeafRange{start: 5, end: 9}
	r = w.rangesFor(3)
	if r[2] != (columnarLeafRange{}) {
		t.Fatalf("rangesFor failed to clear prior entry: %+v", r[2])
	}
	_ = w.rangesFor(columnarMaxRetainedRanges + 1)
	w.reset()
	if w.ranges != nil || len(w.fences) != 0 || cap(w.fences) > columnarFenceArenaBytes {
		t.Fatalf("unexpected post-reset state: ranges=%d fences=%d/%d", len(w.ranges), len(w.fences), cap(w.fences))
	}
	// Overflow-safe fit estimation.
	if got := (columnarFit{rows: 1 << 20, bytes: 1}).fill(10); got != 10 {
		t.Fatalf("columnarFit.fill overflowed: got %d, want 10", got)
	}
	if got := (columnarFit{rows: 0, bytes: 100}).fill(10); got != 10 {
		t.Fatalf("columnarFit.fill zero rows: got %d, want 10", got)
	}
	// Overflow-safe budget check.
	tbl := &Table{
		options: normalizedFileStoreOptions{
			maxTransactionPages: 64,
			Options:             Options{MaxRetiredExtents: 64},
		},
		freeFoldLimit: 4,
	}
	if !tbl.structuralTxExceedsBudget(int(^uint(0)>>1), 0, 1) {
		t.Fatal("structuralTxExceedsBudget failed to reject overflowing stagedLeaves")
	}
	if !tbl.structuralTxExceedsBudget(0, int(^uint(0)>>1), 1) {
		t.Fatal("structuralTxExceedsBudget failed to reject overflowing retiredLeaves")
	}
}

func TestColumnarOrderNestedOffsets(t *testing.T) {
	for _, tc := range []struct {
		keys []string
		want []int
	}{
		{[]string{"a", "b", "c", "d"}, []int{0, 1, 2, 3}},
		{[]string{"d", "a", "b", "b", "c"}, []int{1, 3, 4, 0}},
	} {
		keys := make([][]byte, len(tc.keys))
		for i, k := range tc.keys {
			keys[i] = []byte(k)
		}
		sorted, order := sortDedupeColumnarKeys(keys)
		if len(sorted) != len(tc.want) {
			t.Fatal(len(sorted))
		}
		for i, idx := range tc.want {
			if order.from(i/2).from(i-i/2).row(0) != idx || !bytes.Equal(sorted[i], keys[idx]) {
				t.Fatalf("row %d should map to %d", i, idx)
			}
		}
	}
}

func TestColumnarRewriteRouterLifetime(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "router.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, batch := buildColumnarTestBatch(0, 1024)
	defer columnbatch.PutBatch(batch)
	write := func() {
		batch.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, batch); err != nil {
			t.Fatal(err)
		}
	}
	write()
	router := table.primaryRouter.Load()
	generation := router.Generation()
	write()
	if table.primaryRouter.Load() != router || router.Generation() <= generation {
		t.Fatal("unobserved rewrite rebuilt router or failed to advance generation")
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	generation = router.Generation()
	before, _ := router.RouteAtRank(0)
	write()
	after, _ := router.RouteAtRank(0)
	if table.primaryRouter.Load() == router || router.Generation() != generation || before.Ref != after.Ref {
		t.Fatal("rewrite modified pinned router")
	}
}

func TestColumnarRewriteSparsePublication(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "sparse.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	for i := range 12 {
		keys, b := buildColumnarTestBatch(i*1024, 1024)
		err := table.PutColumnarBatch(keys, b)
		columnbatch.PutBatch(b)
		if err != nil {
			t.Fatal(err)
		}
	}
	r := table.primaryRouter.Load()
	if r.Len() < 3 {
		t.Fatalf("fixture has only %d leaves", r.Len())
	}
	keys, b := buildColumnarTestBatch(6144, 1)
	defer columnbatch.PutBatch(b)
	b.Cols[1].I64[0]++
	refs := make([]storeio.PageRef, r.Len())
	for step := range 2 {
		for i := range refs {
			route, _ := r.RouteAtRank(i)
			refs[i] = route.Ref
		}
		if step == 0 {
			if err := table.PutColumnarBatch(keys, b); err != nil {
				t.Fatal(err)
			}
		} else if n, err := table.DeleteColumnarKeys(keys); err != nil || n != 1 {
			t.Fatalf("delete %d %v", n, err)
		}
		if table.primaryRouter.Load() != r {
			t.Fatal("sparse edit rebuilt router")
		}
		changed := 0
		for i, ref := range refs {
			route, _ := r.RouteAtRank(i)
			if route.Ref != ref {
				changed++
				if i == 0 || i == len(refs)-1 {
					t.Fatalf("expected interior edit at step %d, got %d of %d", step, i, len(refs))
				}
				if route.Ref.Generation != r.Generation() {
					t.Fatal("stale generation")
				}
			}
		}
		if changed != 1 {
			t.Fatalf("step %d changed %d references", step, changed)
		}
	}
}

func TestColumnarPhysicalPublicationLifetime(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "publication.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, b := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(b)
	write := func() {
		b.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
	write()
	checkReuse := func() {
		write()
		first := table.state.Load()
		if !table.reusableColumnarState(first) {
			t.Fatal("expected reusable state")
		}
		before := *first
		write()
		if table.state.Load() == first || *first != before {
			t.Fatal("overwrote current root")
		}
		write()
		if table.state.Load() != first || first.root.Generation <= before.root.Generation {
			t.Fatal("displaced root was not reused")
		}
	}
	checkReuse()
	func() {
		view, epoch, ok := table.enterReadEpoch()
		if !ok {
			t.Fatal("epoch entry")
		}
		defer epoch.Exit()
		before := *view.state
		for range 3 {
			write()
		}
		if before != *view.state {
			t.Fatal("changed epoch-pinned record")
		}
	}()
	checkReuse()
	func() {
		snap, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		before := *snap.state
		for range 5 {
			write()
			if !table.reusableColumnarState(table.state.Load()) {
				t.Fatal("one pinned snapshot forced immutable roots")
			}
		}
		if before != *snap.state {
			t.Fatal("changed snapshot record")
		}
	}()
	checkReuse()
}

func TestColumnarPhysicalPublicationObservers(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "observer.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, b := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(b)
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var last uint64
		for !stop.Load() {
			gen, n := table.Generation(), table.Len()
			if gen < last || (n != 0 && n != 50) {
				t.Errorf("observer saw generation %d after %d, rows %d", gen, last, n)
				return
			}
			last = gen
			if view, epoch, ok := table.enterReadEpoch(); ok {
				before := *view.state
				_ = table.StateMetrics()
				after := *view.state
				epoch.Exit()
				if before != after {
					t.Error("unstable record")
					return
				}
			}
		}
	}()
	defer func() { stop.Store(true); wg.Wait() }()
	for range 24 {
		b.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
}

// A writer can have no registered readers while a queued callback, an older
// durable watermark or a checkpoint still owns one of the publications.
func TestColumnarPhysicalPublicationOwners(t *testing.T) {
	var table Table
	pub := new(columnarPublications)
	slots := &pub.roots
	slots[2].root.Generation = 7
	leases, err := storeio.NewGenerationLeases(storeio.GenerationLeaseOptions{MaxLeases: 1})
	if err != nil {
		t.Fatal(err)
	}
	table.leases = leases
	pin, err := leases.Acquire(7)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Release()
	slots[0].root.Generation = 1
	slots[1].root.Generation = 2
	table.columnarCuts.Store(pub)
	table.state.Store(&slots[1])
	before := *slots
	next := fileStoreState{}
	next.root.Generation = 3
	check := func(owner string) {
		t.Helper()
		got := table.columnarStateLocked(next, false)
		if *slots != before || table.reusableColumnarState(got) || *got != next {
			t.Fatalf("overwrote %s", owner)
		}
	}
	table.visibleState.Store(&slots[0])
	check("visible root")
	table.visibleState.Store(&slots[1])
	table.durableState.Store(&slots[0])
	check("durable root")
	table.durableState.Store(&slots[1])
	table.primaryCheckpointBase = &slots[0]
	check("checkpoint")
	table.primaryCheckpointBase = nil
	table.pendingVisible = []*fileStoreState{&slots[0], nil, nil, &slots[1]}
	table.pendingHead = 3
	table.pendingCount = 2
	check("pending callback")
	table.pendingCount = 1
	if got := table.columnarStateLocked(next, false); got != &slots[0] || *got != next {
		t.Fatal("unowned root was not reused")
	}
}

func TestColumnarPinnedRouterGenerations(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "pinned.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, b := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(b)
	write := func() {
		b.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
	write()
	snapshots := [2]*Snapshot{}
	values := [2]int64{}
	for i := range snapshots {
		snap, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		snapshots[i] = snap
		values[i] = b.Cols[1].I64[0]
		write()
		detached := table.primaryRouter.Load()
		if detached == snap.primaryRouter {
			t.Fatal("modified a pinned router")
		}
		for range 4 {
			write()
			if table.primaryRouter.Load() != detached {
				t.Fatal("rebuilt a private tablet")
			}
		}
	}
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	for i, snap := range snapshots {
		if snap.primaryRouter.Generation() != snap.Generation() {
			t.Fatal("advanced pinned router")
		}
		found, err := snap.GetColumnarInto(keys[0], []int{1}, dst)
		if err != nil || !found || dst.Cols[0].Int64(0) != values[i] {
			t.Fatalf("snapshot %d: found=%t err=%v", i, found, err)
		}
	}
}

func TestColumnarPinnedRouterRotation(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "rotate.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	for i := range 12 {
		keys, b := buildColumnarTestBatch(i*1024, 1024)
		err := table.PutColumnarBatch(keys, b)
		columnbatch.PutBatch(b)
		if err != nil {
			t.Fatal(err)
		}
	}
	original := table.primaryRouter.Load()
	if original.Len() < 3 {
		t.Fatalf("fixture has only %d leaves", original.Len())
	}
	ids := [2]int{0, 12287}
	want := [2]int64{1, 288}
	var snap Snapshot
	defer snap.Close()
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var alternate *storeio.ResidentPrimaryRouter
	for round := range 6 {
		if err := table.SnapshotInto(&snap); err != nil {
			t.Fatal(err)
		}
		pinned := snap.primaryRouter
		before := want
		// Reuse a router that missed both edits from the previous round.
		// The second leaf must be current even before this round edits it.
		for i, id := range ids {
			keys, b := buildColumnarTestBatch(id, 1)
			want[i]++
			b.Cols[1].I64[0] = want[i]
			err := table.PutColumnarBatch(keys, b)
			columnbatch.PutBatch(b)
			if err != nil {
				t.Fatal(err)
			}
			live := table.primaryRouter.Load()
			if round == 0 && i == 0 {
				alternate = live
			}
			if live == pinned || (round%2 == 0 && live != alternate) || (round%2 == 1 && live != original) {
				t.Fatalf("unexpected router at round %d edit %d", round, i)
			}
			if pinned.Generation() != snap.Generation() {
				t.Fatal("modified pinned router")
			}
			for j, probe := range ids {
				key := []byte(fmt.Sprintf("row:%08d", probe))
				if found, err := table.GetColumnarInto(key, []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != want[j] {
					t.Fatalf("live row %d round %d edit %d: %v", probe, round, i, err)
				}
				if found, err := snap.GetColumnarInto(key, []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != before[j] {
					t.Fatalf("snapshot row %d round %d edit %d: %v", probe, round, i, err)
				}
			}
		}
	}
}

func TestColumnarPinnedCleanFrameReuse(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "clean.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, b := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(b)
	write := func() {
		b.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
	write()
	write()
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	old := b.Cols[1].I64[0]
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	read := func() {
		found, err := snap.GetColumnarInto(keys[0], []int{1}, dst)
		if err != nil || !found || dst.Cols[0].Int64(0) != old {
			t.Fatalf("old row found=%v err=%v", found, err)
		}
	}
	read()
	initial := table.cache.Stats()
	for range 24 {
		write()
	}
	after := table.cache.Stats()
	if after.ReadyFrames > initial.ReadyFrames+4 {
		t.Fatalf("retained superseded frames: %d -> %d", initial.ReadyFrames, after.ReadyFrames)
	}
	read()
	if table.cache.Stats().PageReads != after.PageReads {
		t.Fatal("warm snapshot reread a page")
	}
	newer, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer newer.Close()
	want := b.Cols[1].I64[0]
	write()
	before := table.cache.Stats().PageReads
	if found, err := newer.GetColumnarInto(keys[0], []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != want {
		t.Fatalf("newer snapshot found=%v err=%v", found, err)
	}
	if table.cache.Stats().PageReads != before {
		t.Fatal("newer snapshot reread a page")
	}
	read()
	if table.cache.Stats().PageReads <= before {
		t.Fatal("expected a reload from the snapshot's durable root")
	}
	if found, err := table.GetColumnarInto(keys[0], []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != b.Cols[1].I64[0] {
		t.Fatalf("live row found=%v err=%v", found, err)
	}
}
