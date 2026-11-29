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
		b.Cols[1].AppendInt64(int64((id%1000) + 1))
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
				b.Cols[1].AppendInt64(int64((id%1000) + 1))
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

	// Mutate collection: update first 100 rows and delete rows 200..399.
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

	// Current collection must observe 300 rows and updated values.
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

	// Attempting columnar scan or put on non-empty VCS1 collection must fail closed.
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

	// 1. Build VCSB columnar collection on disk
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

	// 2. Build VCS1 document collection on disk with identical data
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
		t.Fatalf("CompactOnline on VCSB collection failed: %v", err)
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
