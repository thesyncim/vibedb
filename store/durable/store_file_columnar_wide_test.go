package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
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
		var appBuf []byte
		if err := snap.ScanColumnarRawStripesInto(&rawSc, func(v *ColumnarRawBlockView) error {
			var err error
			appBuf, err = v.AppendStripeInto(appBuf)
			return err
		}); err != nil {
			t.Fatalf("AppendStripeInto warmup: %v", err)
		}
		if string(appBuf) != string(stripeBuf) {
			t.Fatalf("AppendStripeInto bytes mismatch: got %d want %d", len(appBuf), len(stripeBuf))
		}
		appAllocs := testing.AllocsPerRun(50, func() {
			appBuf = appBuf[:0]
			_ = snap.ScanColumnarRawStripesInto(&rawSc, func(v *ColumnarRawBlockView) error {
				var err error
				appBuf, err = v.AppendStripeInto(appBuf)
				return err
			})
		})
		if appAllocs != 0 {
			t.Fatalf("warm overflow AppendStripeInto allocs = %.2f, want 0", appAllocs)
		}
	}
}

func TestColumnarWideClusterMatchesStableOrder(t *testing.T) {
	_, batch := makeLogWideBatch(1024, 0, -1, "")
	var scratch wideClusterScratch
	// Compare counting sort, ranked suffixes, and a prefix that exceeds
	// the bucket budget against a stable comparison of the original rows.
	for _, cols := range [][]int{{3, 4, 1}, {3, 1, 4}, {1, 4}, {4, 3, 4}} {
		order := make([]int, batch.Rows)
		for i := range order {
			order[i] = i
		}
		slices.SortStableFunc(order, func(a, b int) int {
			for _, col := range cols {
				if cmp := compareWideColRows(&batch.Cols[col], a, b); cmp != 0 {
					return cmp
				}
			}
			return 0
		})
		sorted, err := scratch.cluster(batch, cols)
		if err != nil {
			t.Fatalf("cluster by %v: %v", cols, err)
		}
		for i, row := range order {
			if sorted.Cols[0].I64[i] != batch.Cols[0].I64[row] {
				t.Fatalf("cluster by %v at position %d: want source row %d", cols, i, row)
			}
		}
		scratch.detach()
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

	// Insert 40,000 rows in standard <= 4096-row VCLF leaves.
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

	var scratch WideBlockScratch
	var p0, p1 PreparedWideBlock
	if err := p0.Prepare(keys0, wb0, []int{3, 0}, []int{3, 4}, 1, &scratch); err != nil {
		t.Fatalf("Prepare 0: %v", err)
	}
	if err := p1.Prepare(keys1, wb1, []int{3, 0}, []int{3, 4}, uint64(block0Rows+1), &scratch); err != nil {
		t.Fatalf("Prepare 1: %v", err)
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

	// Seal while the reusable extents have not yet been loaded.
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

func makeLogWideBatchWithRange(rows int, keyBase uint64, tsStart, tsStep int64, nullEvery int, needleRow int, needle string) ([][]byte, *columnbatch.WideBatch) {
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
	keys := make([][]byte, rows)
	keyArena := make([]byte, rows*8)
	for r := 0; r < rows; r++ {
		off := r * 8
		binary.BigEndian.PutUint64(keyArena[off:off+8], keyBase+uint64(r))
		keys[r] = keyArena[off : off+8 : off+8]

		if nullEvery > 0 && r%nullEvery == 0 {
			wb.Cols[0].SetNull(r)
		} else {
			wb.Cols[0].I64[r] = tsStart + int64(r)*tsStep
		}
		wb.Cols[1].I64[r] = 200
		wb.Cols[2].F64[r] = 3.5 + float64(r%40)*0.25
		sv := services[r%len(services)]
		ao := len(wb.Cols[3].Arena)
		wb.Cols[3].Arena = append(wb.Cols[3].Arena, sv...)
		wb.Cols[3].Refs[r] = columnbatch.PackRef(ao, len(sv))
		body := fmt.Sprintf("INFO req=%d service=%s path=/api/v2/events/%d payload=ok_status_200_%d", r, sv, r%128, r%17)
		if r == needleRow {
			body = needle
		}
		bo := len(wb.Cols[4].Arena)
		wb.Cols[4].Arena = append(wb.Cols[4].Arena, body...)
		wb.Cols[4].Refs[r] = columnbatch.PackRef(bo, len(body))
	}
	wb.Rows = rows
	return keys, &wb
}

func TestColumnarWideAppendRetryAndPinnedExpiry(t *testing.T) {
	f := openTestFile(t, filepath.Join(t.TempDir(), "append.vjc"))
	defer f.Close()
	table, err := Create(f, Options{ColumnarCols: logColumnarSpecs(), Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := table.Close(); err != nil {
			t.Error(err)
		}
	}()

	const rows = 256
	var scratch WideBlockScratch
	prepare := func(first uint64) PreparedWideBlock {
		t.Helper()
		keys, batch := makeLogWideBatchWithRange(rows, first, int64(first), 1, 0, -1, "")
		var block PreparedWideBlock
		if err := block.Prepare(keys, batch, nil, nil, 1, &scratch); err != nil {
			t.Fatal(err)
		}
		return block
	}
	first := prepare(1)
	if err := table.PutColumnarWideBlocks([]PreparedWideBlock{first}); err != nil {
		t.Fatal(err)
	}
	pinned, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()

	// The overlap is detected after staging the existing leaf.
	if err := table.AppendColumnarWideBlocks([]PreparedWideBlock{first}); !errors.Is(err, storeio.ErrInvalidWrite) {
		t.Fatalf("overlapping append returned %v", err)
	}
	if table.Generation() != pinned.Generation() {
		t.Fatal("rejected append published a generation")
	}
	if err := table.AppendColumnarWideBlocks([]PreparedWideBlock{prepare(rows + 1)}); err != nil {
		t.Fatalf("retry append: %v", err)
	}
	const cutoff = rows/2 + 1
	stats, err := table.ExpireWideColumnarBefore(0, cutoff, nil)
	if err != nil || stats.FilteredBlocks != 1 || stats.KeptBlocks != 1 || stats.RowsDropped != rows/2 {
		t.Fatalf("expire = %+v, %v", stats, err)
	}
	current, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()

	checkKeys := func(s *Snapshot, first, last uint64) {
		t.Helper()
		next := first
		err := s.ScanColumnarRawStripesInto(nil, func(v *ColumnarRawBlockView) error {
			keys, _, err := materializeKeysForTest(v, nil, nil)
			if err != nil {
				return err
			}
			for _, key := range keys {
				if len(key) != 8 || binary.BigEndian.Uint64(key) != next {
					return fmt.Errorf("key %x, want %d", key, next)
				}
				next++
			}
			return nil
		})
		if err != nil || next != last+1 {
			t.Fatalf("generation %d scanned through %d, want %d, err=%v", s.Generation(), next-1, last, err)
		}
	}
	checkKeys(pinned, 1, rows)
	checkKeys(current, cutoff, 2*rows)
}

func TestWideColumnarExpireBeforeO1DropKeepAndStraddle(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "expire_wide.vjc")
	f := openTestFile(t, path)
	tbl, err := Create(f, Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const blockRows = storeio.ColumnarWideLeafMaxRows
	const cutoff = int64(5_000_000)

	// Block 0: all ts in [0, 65536) < cutoff -> O(1) full drop.
	keys0, wb0 := makeLogWideBatchWithRange(blockRows, 1, 0, 1, 0, -1, "")
	// Block 1: straddles cutoff (ts in [4_967_232, 5_032_768)), plus NULL ts rows preserved.
	keys1, wb1 := makeLogWideBatchWithRange(blockRows, uint64(blockRows+1), cutoff-32_768, 1, 10_000, -1, "")
	// Block 2: all ts >= 7_200_000 -> untouched keep (overflow chains reused!).
	const needle = "surviving_block2_needle_99"
	keys2, wb2 := makeLogWideBatchWithRange(blockRows, uint64(2*blockRows+1), 7_200_000, 1, 0, 500, needle)

	var wantKept1, wantNull1 uint64
	for r := 0; r < blockRows; r++ {
		if wb1.Cols[0].IsNull(r) {
			wantKept1++
			wantNull1++
		} else if wb1.Cols[0].I64[r] >= cutoff {
			wantKept1++
		}
	}
	wantDropped1 := uint64(blockRows) - wantKept1

	var scratch WideBlockScratch
	var p0, p1, p2 PreparedWideBlock
	if err := p0.Prepare(keys0, wb0, nil, []int{3, 4}, 1, &scratch); err != nil {
		t.Fatalf("Prepare 0: %v", err)
	}
	if err := p1.Prepare(keys1, wb1, nil, []int{3, 4}, 1, &scratch); err != nil {
		t.Fatalf("Prepare 1: %v", err)
	}
	if err := p2.Prepare(keys2, wb2, nil, []int{3, 4}, 1, &scratch); err != nil {
		t.Fatalf("Prepare 2: %v", err)
	}
	if err := tbl.PutColumnarWideBlocks([]PreparedWideBlock{p0, p1, p2}); err != nil {
		t.Fatalf("PutColumnarWideBlocks: %v", err)
	}

	// Expire < cutoff on a fresh reopened handle (c.freeLoaded == false).
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	rf := openTestFile(t, path)
	tbl, err = Open(rf, Options{ColumnarCols: logColumnarSpecs(), Durability: DurabilitySync})
	if err != nil {
		rf.Close()
		t.Fatalf("Open: %v", err)
	}
	stats, err := tbl.ExpireWideColumnarBefore(0, cutoff, []int{3, 4})
	if err != nil {
		tbl.Close()
		rf.Close()
		t.Fatalf("ExpireWideColumnarBefore: %v", err)
	}
	wantRowsDropped := uint64(blockRows) + wantDropped1
	wantRowsKept := wantKept1 + uint64(blockRows)
	if stats.InputLeaves != 3 || stats.DroppedBlocks != 1 || stats.FilteredBlocks != 1 || stats.KeptBlocks != 1 {
		tbl.Close()
		rf.Close()
		t.Fatalf("unexpected block stats: %+v", stats)
	}
	if stats.RowsDropped != wantRowsDropped || stats.RowsKept != wantRowsKept {
		tbl.Close()
		rf.Close()
		t.Fatalf("unexpected row stats: %+v (want dropped=%d kept=%d)", stats, wantRowsDropped, wantRowsKept)
	}

	// No-op expire (cutoff <= min remaining non-null ts) touches nothing.
	noopStats, err := tbl.ExpireWideColumnarBefore(0, 0, []int{3, 4})
	if err != nil {
		tbl.Close()
		rf.Close()
		t.Fatalf("noop ExpireWideColumnarBefore: %v", err)
	}
	if noopStats.DroppedBlocks != 0 || noopStats.FilteredBlocks != 0 || noopStats.KeptBlocks != 2 || noopStats.RowsKept != wantRowsKept {
		tbl.Close()
		rf.Close()
		t.Fatalf("unexpected noop stats: %+v", noopStats)
	}

	// Verify surviving rows, zero expired rows, NULL preservation, and needle.
	scanDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(scanDst)
	var gotRows, gotNulls uint64
	var sawNeedle bool
	if err := tbl.ScanColumnarInto([]int{0, 4}, scanDst, func(b *columnbatch.Batch) error {
		for r := 0; r < b.Rows; r++ {
			gotRows++
			if b.Cols[0].IsNull(r) {
				gotNulls++
			} else if b.Cols[0].I64[r] < cutoff {
				return fmt.Errorf("found expired ts=%d < cutoff=%d", b.Cols[0].I64[r], cutoff)
			}
			if string(b.Cols[1].Bytes(r)) == needle {
				sawNeedle = true
			}
		}
		return nil
	}); err != nil {
		tbl.Close()
		rf.Close()
		t.Fatalf("ScanColumnarInto after expire: %v", err)
	}
	if gotRows != wantRowsKept || gotNulls != wantNull1 || !sawNeedle {
		tbl.Close()
		rf.Close()
		t.Fatalf("gotRows=%d (want %d) gotNulls=%d (want %d) sawNeedle=%v", gotRows, wantRowsKept, gotNulls, wantNull1, sawNeedle)
	}

	// Post-expire INSERT exercises reclaimer / refreshReusable cleanly!
	var newKey [8]byte
	binary.BigEndian.PutUint64(newKey[:], uint64(3*blockRows+1))
	nb := columnbatch.GetBatch()
	defer columnbatch.PutBatch(nb)
	nb.ResetSchema(logColumnarSpecs()...)
	nb.Cols[0].AppendInt64(9_000_000)
	nb.Cols[1].AppendInt64(201)
	nb.Cols[2].AppendFloat64(1.25)
	nb.Cols[3].AppendString("auth")
	nb.Cols[4].AppendString("post_expire_row")
	nb.Rows = 1
	if err := tbl.PutColumnarBatches([][]byte{newKey[:]}, []*columnbatch.Batch{nb}); err != nil {
		tbl.Close()
		rf.Close()
		t.Fatalf("post-expire INSERT: %v", err)
	}

	if err := tbl.Close(); err != nil {
		rf.Close()
		t.Fatalf("Close after expire+insert: %v", err)
	}
	rf.Close()

	// Reopen and Verify() integrity.
	rf2 := openTestFile(t, path)
	defer rf2.Close()
	report, err := Verify(rf2)
	if err != nil || !report.OK() {
		t.Fatalf("Verify after expire+insert failed: err=%v findings=%+v", err, report.Findings)
	}
	tbl2, err := Open(rf2, Options{ColumnarCols: logColumnarSpecs(), Durability: DurabilitySync})
	if err != nil {
		t.Fatalf("Open after verify: %v", err)
	}
	defer tbl2.Close()

	// Verify exact row count = wantRowsKept + 1 after reopen.
	var finalRows uint64
	if err := tbl2.ScanColumnarInto([]int{0}, scanDst, func(b *columnbatch.Batch) error {
		finalRows += uint64(b.Rows)
		return nil
	}); err != nil {
		t.Fatalf("final scan: %v", err)
	}
	if finalRows != wantRowsKept+1 {
		t.Fatalf("finalRows=%d want %d", finalRows, wantRowsKept+1)
	}

	// Verify dropping 100% of blocks (fresh NULL-free table) leaves empty valid file.
	pathAll := filepath.Join(dir, "expire_all.vjc")
	fa := openTestFile(t, pathAll)
	ta, err := Create(fa, Options{ColumnarCols: logColumnarSpecs(), Durability: DurabilitySync})
	if err != nil {
		fa.Close()
		t.Fatalf("Create expire_all: %v", err)
	}
	ka, wba := makeLogWideBatchWithRange(4096, 1, 100, 1, 0, -1, "")
	if err := ta.PutColumnarWideBatch(ka, wba, nil, []int{3, 4}); err != nil {
		ta.Close()
		fa.Close()
		t.Fatalf("PutColumnarWideBatch expire_all: %v", err)
	}
	allStats, err := ta.ExpireWideColumnarBefore(0, 10_000, []int{3, 4})
	if err != nil {
		ta.Close()
		fa.Close()
		t.Fatalf("ExpireWideColumnarBefore all: %v", err)
	}
	if allStats.DroppedBlocks != 1 || allStats.RowsDropped != 4096 || allStats.RowsKept != 0 {
		ta.Close()
		fa.Close()
		t.Fatalf("unexpected expire_all stats: %+v", allStats)
	}
	if err := ta.Close(); err != nil {
		fa.Close()
		t.Fatalf("Close expire_all: %v", err)
	}
	reportAll, err := Verify(fa)
	fa.Close()
	if err != nil || !reportAll.OK() {
		t.Fatalf("Verify expire_all failed: err=%v findings=%+v", err, reportAll.Findings)
	}
}

func BenchmarkEncodeBytesColRanks(b *testing.B) {
	_, wb := makeLogWideBatch(16384, 1, -1, "")
	col := &wb.Cols[2]
	if col.Type != columnbatch.TypeBytes {
		col = &wb.Cols[3]
	}
	var scratch bytesRankScratch
	ranks, _ := scratch.encode(nil, col, wb.Rows)
	var card int
	b.ReportAllocs()
	for b.Loop() {
		ranks, card = scratch.encode(ranks, col, wb.Rows)
		if len(ranks) != wb.Rows || card <= 1 {
			b.Fatalf("encode: len=%d card=%d", len(ranks), card)
		}
	}
}

func materializeKeysForTest(v *ColumnarRawBlockView, dst [][]byte, arena []byte) ([][]byte, []byte, error) {
	if !v.wide.HasKeysOverflow() {
		leaf := v.wide.Leaf()
		var ok bool
		dst, arena, ok = leaf.DecodeKeysInto(dst, arena)
		if !ok {
			return dst, arena, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return dst, arena, nil
	}
	keyBuf, err := v.table.appendColumnarOverflowChain(
		nil, v.wide.KeyOverflowHead(), v.wide.KeyBlockTotalBytes(), v.state,
	)
	if err != nil {
		return dst, arena, err
	}
	var ok bool
	dst, arena, ok = columnbatch.DecodeKeyBlockInto(keyBuf, v.wide.Rows(), dst, arena)
	if !ok {
		return dst, arena, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return dst, arena, nil
}

func TestScanColumnarRawStripesParallelCtxInto(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raw_par.vjc")
	f := openTestFile(t, path)
	defer f.Close()
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "tag", Type: columnbatch.TypeBytes},
	}
	tbl, err := Create(f, Options{
		ColumnarCols:  specs,
		Durability:    DurabilitySync,
		ResidentBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer tbl.Close()

	// Single-leaf fast path + WSK1 verification.
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(specs...)
	keys := make([][]byte, 200)
	for i := range keys {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i+1))
		keys[i] = k
		b.Cols[0].AppendInt64(int64(i + 1))
		b.Cols[1].AppendBytes([]byte(fmt.Sprintf("tag-%04d", i)))
	}
	b.Rows = len(keys)
	if err := tbl.PutColumnarBatch(keys, b); err != nil {
		t.Fatalf("PutColumnarBatch: %v", err)
	}

	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	var sc ColumnarRawParallelScanScratch
	defer sc.Release()
	var seen atomic.Int64
	if err := snap.ScanColumnarRawStripesParallelCtxInto(&sc, 4, &seen, func(ctx any, _ int, v *ColumnarRawBlockView) error {
		if !v.SkipMeta().Valid() {
			return fmt.Errorf("expected WSK1 skip metadata on PutColumnarBatch leaf")
		}
		minV, maxV, hasNull, allNull, ok := v.SkipMeta().Int64Bounds(0)
		if !ok || hasNull || allNull || minV != 1 || maxV != 200 {
			return fmt.Errorf("unexpected id bounds: min=%d max=%d hasNull=%v allNull=%v ok=%v", minV, maxV, hasNull, allNull, ok)
		}
		ctx.(*atomic.Int64).Add(int64(v.Rows()))
		return nil
	}); err != nil {
		t.Fatalf("single-leaf scan: %v", err)
	}
	if got := seen.Load(); got != 200 {
		t.Fatalf("single-leaf rows=%d want 200", got)
	}

	// Expand into many leaves for multi-worker resident-router & catalog-fallback scans.
	const totalBatches = 16
	const rowsPerBatch = 2048
	var wantRows int64 = 200
	for bi := range totalBatches {
		b.ResetSchema(specs...)
		mk := make([][]byte, rowsPerBatch)
		for i := range rowsPerBatch {
			id := int64(1000 + bi*rowsPerBatch + i)
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(id))
			mk[i] = k
			b.Cols[0].AppendInt64(id)
			b.Cols[1].AppendBytes([]byte(fmt.Sprintf("payload-%06d-abcdef0123456789", id)))
		}
		b.Rows = rowsPerBatch
		if err := tbl.PutColumnarBatch(mk, b); err != nil {
			t.Fatalf("PutColumnarBatch %d: %v", bi, err)
		}
		wantRows += rowsPerBatch
	}

	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 2: %v", err)
	}
	defer snap2.Close()

	// Resident router parallel scan + 0 allocs/op warm.
	var counts [4]atomic.Int64
	fn := func(ctx any, w int, v *ColumnarRawBlockView) error {
		if !v.SkipMeta().Valid() {
			return fmt.Errorf("expected WSK1 skip metadata")
		}
		ctx.(*[4]atomic.Int64)[w].Add(int64(v.Rows()))
		return nil
	}
	checkScan := func(workers int, expectAll bool) {
		t.Helper()
		if err := snap2.ScanColumnarRawStripesParallelCtxInto(&sc, workers, &counts, fn); err != nil {
			t.Fatalf("parallel scan: %v", err)
		}
		var total int64
		for w := range workers {
			rows := counts[w].Swap(0)
			if expectAll && rows == 0 {
				t.Fatalf("worker %d/%d received no warmup routes", w, workers)
			}
			total += rows
		}
		if total != wantRows {
			t.Fatalf("parallel rows=%d want %d", total, wantRows)
		}
	}
	checkScan(4, true)
	checkScan(4, false)
	checkScan(2, true)
	checkScan(4, true)
	allocs := testing.AllocsPerRun(20, func() {
		if err := snap2.ScanColumnarRawStripesParallelCtxInto(&sc, 4, &counts, fn); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm ScanColumnarRawStripesParallelCtxInto allocs=%v, want 0", allocs)
	}

	// workers <= 1 path.
	var singleRows atomic.Int64
	if err := snap2.ScanColumnarRawStripesParallelCtxInto(&sc, 1, &singleRows, func(ctx any, w int, v *ColumnarRawBlockView) error {
		if w != 0 {
			return fmt.Errorf("expected worker 0, got %d", w)
		}
		ctx.(*atomic.Int64).Add(int64(v.Rows()))
		return nil
	}); err != nil {
		t.Fatalf("workers=1 scan: %v", err)
	}
	if singleRows.Load() != wantRows {
		t.Fatalf("workers=1 rows=%d want %d", singleRows.Load(), wantRows)
	}

	// Error propagation across workers.
	for w := range counts {
		counts[w].Store(0)
	}
	sentinel := errors.New("stop raw scan")
	var tripped atomic.Bool
	err = snap2.ScanColumnarRawStripesParallelCtxInto(&sc, 4, &tripped, func(ctx any, _ int, _ *ColumnarRawBlockView) error {
		if ctx.(*atomic.Bool).CompareAndSwap(false, true) {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}

	// Catalog fallback path (primaryRouter == nil).
	savedRouter := tbl.primaryRouter.Swap(nil)
	defer tbl.primaryRouter.Store(savedRouter)
	// The failed scan must not suppress warmup on retry.
	checkScan(4, true)
	var catRows atomic.Int64
	if err := snap2.ScanColumnarRawStripesParallelCtxInto(&sc, 4, &catRows, func(ctx any, _ int, v *ColumnarRawBlockView) error {
		ctx.(*atomic.Int64).Add(int64(v.Rows()))
		return nil
	}); err != nil {
		t.Fatalf("catalog fallback scan: %v", err)
	}
	if catRows.Load() != wantRows {
		t.Fatalf("catalog fallback rows=%d want %d", catRows.Load(), wantRows)
	}

	snap.Close()
	snap2.Close()
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	report, err := Verify(f)
	if err != nil || !report.OK() {
		t.Fatalf("Verify failed: err=%v findings=%+v", err, report.Findings)
	}
}
