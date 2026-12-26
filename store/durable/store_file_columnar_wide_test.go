package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func openTestFile(t *testing.T, path string) *os.File {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("OpenFile(%s): %v", path, err)
	}
	return f
}

func logColumnarSpecs() []columnbatch.ColSpec {
	return []columnbatch.ColSpec{
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "body", Type: columnbatch.TypeBytes},
	}
}

func makeLogWideBatch(rows int, baseTS int64, needleRow int, needle string) ([][]byte, *columnbatch.WideBatch) {
	specs := logColumnarSpecs()
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	nw := columnbatch.NullWords(rows)
	for i := range wb.Cols {
		wb.Cols[i].Rows = rows
		wb.Cols[i].Nulls = make([]uint64, nw)
	}
	wb.Cols[0].I64 = make([]int64, rows)
	wb.Cols[1].I64 = make([]int64, rows)
	wb.Cols[2].F64 = make([]float64, rows)
	wb.Cols[3].Refs = make([]uint64, rows)
	wb.Cols[4].Refs = make([]uint64, rows)

	services := []string{"auth", "billing", "catalog", "gateway", "orders", "search"}
	statuses := []int64{200, 200, 200, 201, 404, 500}
	keys := make([][]byte, rows)
	keyArena := make([]byte, rows*8)

	for r := 0; r < rows; r++ {
		off := r * 8
		binary.BigEndian.PutUint64(keyArena[off:off+8], uint64(r+1))
		keys[r] = keyArena[off : off+8 : off+8]

		wb.Cols[0].I64[r] = baseTS + int64(r)*100
		wb.Cols[1].I64[r] = statuses[r%len(statuses)]
		wb.Cols[2].F64[r] = 2.5 + float64(r%80)*0.5
		if r%29 == 0 {
			wb.Cols[3].SetNull(r)
		} else {
			sv := services[r%len(services)]
			ao := len(wb.Cols[3].Arena)
			wb.Cols[3].Arena = append(wb.Cols[3].Arena, sv...)
			wb.Cols[3].Refs[r] = columnbatch.PackRef(ao, len(sv))
		}
		var body string
		if r == needleRow {
			body = needle
		} else {
			body = fmt.Sprintf("handled request method=GET path=/api/v1/resource/%d ok", r%64)
		}
		bo := len(wb.Cols[4].Arena)
		wb.Cols[4].Arena = append(wb.Cols[4].Arena, body...)
		wb.Cols[4].Refs[r] = columnbatch.PackRef(bo, len(body))
	}
	wb.Rows = rows
	return keys, &wb
}

func TestWideColumnar65536ReopenVerifyAndSkip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wide.vjc")
	f := openTestFile(t, path)
	opts := Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	}
	tbl, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const rows = storeio.ColumnarWideLeafMaxRows
	const needleRow = 41234
	const needle = "fatal downstream_circuit_open on shard-11 timeout"
	keys, wb := makeLogWideBatch(rows, 1_700_000_000_000, needleRow, needle)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, []int{3, 4}); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	// Verify point lookup on a sealed 65,536-row block works before close.
	pointDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(pointDst)
	found, err := tbl.GetColumnarInto(keys[needleRow], []int{0, 4}, pointDst)
	if err != nil || !found || pointDst.Rows != 1 {
		t.Fatalf("GetColumnarInto: found=%v rows=%d err=%v", found, pointDst.Rows, err)
	}
	if got := string(pointDst.Cols[1].Bytes(0)); got != needle {
		t.Fatalf("point body = %q, want %q", got, needle)
	}

	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	// Reopen and verify integrity.
	rf := openTestFile(t, path)
	defer rf.Close()
	reopened, err := Open(rf, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer reopened.Close()

	report, err := Verify(rf)
	if err != nil {
		t.Fatalf("Verify: %v (findings=%v)", err, report.Findings)
	}
	if !report.OK() {
		t.Fatalf("Verify not OK: %+v", report.Findings)
	}

	// Scan via ScanColumnarInto (streams in 4,096-row chunks).
	scanDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(scanDst)
	var total int
	var sawNeedle bool
	if err := reopened.ScanColumnarInto([]int{0, 4}, scanDst, func(b *columnbatch.Batch) error {
		total += b.Rows
		for r := 0; r < b.Rows; r++ {
			if string(b.Cols[1].Bytes(r)) == needle {
				sawNeedle = true
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto: %v", err)
	}
	if total != rows || !sawNeedle {
		t.Fatalf("scan total=%d want %d sawNeedle=%v", total, rows, sawNeedle)
	}

	// ScanColumnarRawStripesInto: verify skip meta + overflow materialize warm 0 allocs.
	var snap Snapshot
	if err := reopened.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	var (
		rawSc     ColumnarRawScanScratch
		stripeBuf []byte
		blocks    int
		overflows int
	)
	if err := snap.ScanColumnarRawStripesInto(&rawSc, func(v *ColumnarRawBlockView) error {
		blocks++
		if !v.IsWide() || v.Rows() != rows {
			return fmt.Errorf("unexpected block wide=%v rows=%d", v.IsWide(), v.Rows())
		}
		sm := v.SkipMeta()
		if !sm.CanSkipLike(4, []byte("%definitely_absent_zqx%"), false) {
			return errors.New("expected VTT1 skip on absent pattern")
		}
		if sm.CanSkipLike(4, []byte("%downstream_circuit_open%"), false) {
			return errors.New("must not skip matching needle")
		}
		if v.HasStripeOverflow() {
			overflows++
		}
		var err error
		stripeBuf, err = v.MaterializeStripeInto(stripeBuf)
		if err != nil {
			return err
		}
		if len(stripeBuf) != int(v.StripeTotalBytes()) {
			return fmt.Errorf("stripe len=%d want %d", len(stripeBuf), v.StripeTotalBytes())
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarRawStripesInto: %v", err)
	}
	if blocks != 1 {
		t.Fatalf("blocks=%d want 1", blocks)
	}

	// Warm MaterializeStripeInto alloc check.
	if overflows > 0 {
		allocs := testing.AllocsPerRun(50, func() {
			_ = snap.ScanColumnarRawStripesInto(&rawSc, func(v *ColumnarRawBlockView) error {
				var err error
				stripeBuf, err = v.MaterializeStripeInto(stripeBuf)
				return err
			})
		})
		if allocs != 0 {
			t.Fatalf("warm overflow MaterializeStripeInto allocs = %.2f, want 0", allocs)
		}
	}
}

func TestWideColumnarSealClusterAndReseal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seal.vjc")
	f := openTestFile(t, path)
	defer f.Close()
	tbl, err := Create(f, Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer tbl.Close()

	// Insert 40,000 rows in standard <= 4096-row VCSB leaves.
	const totalRows = 40_000
	services := []string{"zeta", "alpha", "mu", "beta"}
	var keys [][]byte
	batches := make([]*columnbatch.Batch, 0, totalRows/2000)
	keyArena := make([]byte, totalRows*8)
	for start := 0; start < totalRows; start += 2000 {
		end := min(totalRows, start+2000)
		b := columnbatch.GetBatch()
		b.ResetSchema(logColumnarSpecs()...)
		for r := start; r < end; r++ {
			off := r * 8
			binary.BigEndian.PutUint64(keyArena[off:off+8], uint64(r+1))
			keys = append(keys, keyArena[off:off+8:off+8])
			b.Cols[0].AppendInt64(1_700_000_000 + int64(r))
			b.Cols[1].AppendInt64(200 + int64(r%5)*100)
			b.Cols[2].AppendFloat64(float64(r%100) * 0.5)
			b.Cols[3].AppendString(services[r%len(services)])
			if r == 25_000 {
				b.Cols[4].AppendString("rare_panic_stacktrace service=beta")
			} else {
				b.Cols[4].AppendString("ok request latency within sla")
			}
		}
		b.Rows = end - start
		batches = append(batches, b)
	}
	if err := tbl.PutColumnarBatches(keys, batches); err != nil {
		for _, b := range batches {
			columnbatch.PutBatch(b)
		}
		t.Fatalf("PutColumnarBatches: %v", err)
	}
	for _, b := range batches {
		columnbatch.PutBatch(b)
	}

	// Seal clustered by (service=3, ts=0) with VTT1 skip filters on (service=3, body=4).
	stats, err := tbl.SealWideColumnar([]int{3, 0}, []int{3, 4})
	if err != nil {
		t.Fatalf("SealWideColumnar: %v", err)
	}
	if stats.RowsSealed != totalRows || stats.WideBlocks != 1 || stats.InputLeaves < 2 {
		t.Fatalf("unexpected seal stats: %+v", stats)
	}

	// Verify rows are clustered by service ("alpha" before "beta" before "mu" before "zeta").
	scanDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(scanDst)
	var gotRows int
	var prevService string
	var sawPanic bool
	if err := tbl.ScanColumnarInto([]int{3, 4}, scanDst, func(b *columnbatch.Batch) error {
		for r := 0; r < b.Rows; r++ {
			sv := string(b.Cols[0].Bytes(r))
			if prevService != "" && sv < prevService {
				return fmt.Errorf("rows not clustered by service: %q after %q", sv, prevService)
			}
			prevService = sv
			if string(b.Cols[1].Bytes(r)) == "rare_panic_stacktrace service=beta" {
				sawPanic = true
			}
			gotRows++
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto after seal: %v", err)
	}
	if gotRows != totalRows || !sawPanic {
		t.Fatalf("gotRows=%d want %d sawPanic=%v", gotRows, totalRows, sawPanic)
	}

	// Re-seal idempotently (verifies old wide block + overflow chains retire cleanly).
	stats2, err := tbl.SealWideColumnar([]int{3, 0}, []int{3, 4})
	if err != nil {
		t.Fatalf("re-seal: %v", err)
	}
	if stats2.RowsSealed != totalRows || stats2.WideBlocks != 1 {
		t.Fatalf("unexpected re-seal stats: %+v", stats2)
	}
}

func TestWideColumnarOverflowCorruptionFailsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "corrupt.vjc")
	f0 := openTestFile(t, path)
	tbl, err := Create(f0, Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	keys, wb := makeLogWideBatch(storeio.ColumnarWideLeafMaxRows, 1_700_000_000, 100, "needle_alpha")
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, []int{4}); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	var ovRef storeio.PageRef
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	if err := snap.ScanColumnarRawStripesInto(nil, func(v *ColumnarRawBlockView) error {
		if v.HasStripeOverflow() {
			ovRef = v.wide.StripeOverflowHead()
		}
		return nil
	}); err != nil {
		snap.Close()
		t.Fatalf("ScanColumnarRawStripesInto: %v", err)
	}
	snap.Close()
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f0.Close()
	if ovRef == (storeio.PageRef{}) {
		t.Skip("65536-row block compressed inline under 64 KiB; no overflow extent to corrupt")
	}

	// Flip a byte inside the overflow page on disk.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], int64(ovRef.Offset)+int64(storeio.PageHeaderSize)+64); err != nil {
		f.Close()
		t.Fatalf("ReadAt: %v", err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], int64(ovRef.Offset)+int64(storeio.PageHeaderSize)+64); err != nil {
		f.Close()
		t.Fatalf("WriteAt: %v", err)
	}
	f.Close()

	rf := openTestFile(t, path)
	defer rf.Close()
	reopened, err := Open(rf, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer reopened.Close()
	var snap2 Snapshot
	if err := reopened.SnapshotInto(&snap2); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap2.Close()
	readErr := snap2.ScanColumnarRawStripesInto(nil, func(v *ColumnarRawBlockView) error {
		_, err := v.MaterializeStripeInto(nil)
		return err
	})
	if readErr == nil {
		t.Fatal("expected CRC corruption on overflow page to fail closed")
	}
}

func TestWideColumnarMultiBlockSealAppendAndVerify(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "multiblock.vjc")
	f := openTestFile(t, path)
	tbl, err := Create(f, Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const block0Rows = storeio.ColumnarWideLeafMaxRows
	const block1Rows = 12_000
	keys0, wb0 := makeLogWideBatch(block0Rows, 1_700_000_000_000, 1000, "needle_blk0")
	keys1, wb1 := makeLogWideBatch(block1Rows, 1_700_000_000_000+int64(block0Rows)*100, 500, "needle_blk1")

	var bldr storeio.ColumnarWideLeafBuilder
	p0, err := PrepareColumnarWideBlock(keys0, wb0, []int{3, 0}, []int{3, 4}, 1, &bldr)
	if err != nil {
		t.Fatalf("PrepareColumnarWideBlock 0: %v", err)
	}
	p1, err := PrepareColumnarWideBlock(keys1, wb1, []int{3, 0}, []int{3, 4}, uint64(block0Rows+1), &bldr)
	if err != nil {
		t.Fatalf("PrepareColumnarWideBlock 1: %v", err)
	}
	if err := tbl.PutColumnarWideBlocks([]PreparedWideBlock{p0, p1}); err != nil {
		t.Fatalf("PutColumnarWideBlocks: %v", err)
	}

	// Re-seal multi-block overflowed-key table (previously failed with
	// "wide external key overflow metadata" due to curKeyArena aliasing).
	stats, err := tbl.SealWideColumnar(nil, []int{3, 4})
	if err != nil {
		t.Fatalf("SealWideColumnar after multi-block wide write: %v", err)
	}
	if stats.RowsSealed != block0Rows+block1Rows || stats.WideBlocks != 2 {
		t.Fatalf("unexpected seal stats: %+v", stats)
	}

	// Append a third block directly without rewriting existing overflow chains.
	const block2Rows = 5_000
	keys2, wb2 := makeLogWideBatch(block2Rows, 1_700_100_000_000, 250, "needle_blk2")
	if err := tbl.AppendColumnarWideBatch(keys2, wb2, []int{3, 0}, []int{3, 4}); err != nil {
		t.Fatalf("AppendColumnarWideBatch: %v", err)
	}

	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	rf := openTestFile(t, path)
	defer rf.Close()
	report, err := Verify(rf)
	if err != nil || !report.OK() {
		t.Fatalf("Verify failed: err=%v findings=%+v", err, report.Findings)
	}
	reopened, err := Open(rf, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer reopened.Close()

	scanDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(scanDst)
	var total int
	var found0, found1, found2 bool
	if err := reopened.ScanColumnarInto([]int{4}, scanDst, func(b *columnbatch.Batch) error {
		total += b.Rows
		for r := 0; r < b.Rows; r++ {
			switch string(b.Cols[0].Bytes(r)) {
			case "needle_blk0":
				found0 = true
			case "needle_blk1":
				found1 = true
			case "needle_blk2":
				found2 = true
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto: %v", err)
	}
	wantTotal := block0Rows + block1Rows + block2Rows
	if total != wantTotal || !found0 || !found1 || !found2 {
		t.Fatalf("got total=%d (want %d) needles=(%v,%v,%v)", total, wantTotal, found0, found1, found2)
	}
}

func TestWideColumnarSealThenInsertVerify(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seal_insert.vjc")
	f := openTestFile(t, path)
	tbl, err := Create(f, Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	// Reopen on a fresh handle so c.freeLoaded starts false — exact condition
	// that triggered "reclaimer already holds N extents" on INSERT after SEAL.
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close initial: %v", err)
	}
	f.Close()

	rf := openTestFile(t, path)
	tbl, err = Open(rf, Options{ColumnarCols: logColumnarSpecs(), Durability: DurabilitySync})
	if err != nil {
		rf.Close()
		t.Fatalf("Open: %v", err)
	}

	const initialRows = 5_000
	keys, wb := makeLogWideBatch(initialRows, 1_700_000_000_000, 123, "needle_before_seal")
	if err := tbl.PutColumnarWideBatch(keys, wb, []int{3, 0}, []int{3, 4}); err != nil {
		tbl.Close()
		rf.Close()
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	// Seal while c.freeLoaded was false at the start of publishWideBlocksModeLocked.
	if _, err := tbl.SealWideColumnar([]int{3, 0}, []int{3, 4}); err != nil {
		tbl.Close()
		rf.Close()
		t.Fatalf("SealWideColumnar: %v", err)
	}
	if err := tbl.Close(); err != nil {
		rf.Close()
		t.Fatalf("Close after seal: %v", err)
	}
	rf.Close()

	// Reopen and insert a new row (forces c.refreshReusable -> Restore!).
	rf2 := openTestFile(t, path)
	defer rf2.Close()
	tbl2, err := Open(rf2, Options{ColumnarCols: logColumnarSpecs(), Durability: DurabilitySync})
	if err != nil {
		t.Fatalf("Open after seal: %v", err)
	}

	// Also seal on this fresh handle (c.freeLoaded == false), then immediately
	// insert on the SAME handle without reopening!
	if _, err := tbl2.SealWideColumnar([]int{3, 0}, []int{3, 4}); err != nil {
		tbl2.Close()
		t.Fatalf("second SealWideColumnar: %v", err)
	}
	var newKey [8]byte
	binary.BigEndian.PutUint64(newKey[:], uint64(initialRows+1))
	nb := columnbatch.GetBatch()
	defer columnbatch.PutBatch(nb)
	nb.ResetSchema(logColumnarSpecs()...)
	nb.Cols[0].AppendInt64(1_700_000_999_000)
	nb.Cols[1].AppendInt64(200)
	nb.Cols[2].AppendFloat64(4.25)
	nb.Cols[3].AppendString("gateway")
	nb.Cols[4].AppendString("needle_after_seal")
	nb.Rows = 1
	if err := tbl2.PutColumnarBatches([][]byte{newKey[:]}, []*columnbatch.Batch{nb}); err != nil {
		tbl2.Close()
		t.Fatalf("PutColumnarBatches immediately after SealWideColumnar: %v", err)
	}
	if err := tbl2.Close(); err != nil {
		t.Fatalf("Close after insert: %v", err)
	}

	report, err := Verify(rf2)
	if err != nil || !report.OK() {
		t.Fatalf("Verify after seal+insert failed: err=%v findings=%+v", err, report.Findings)
	}
}
