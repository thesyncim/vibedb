package durable

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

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
