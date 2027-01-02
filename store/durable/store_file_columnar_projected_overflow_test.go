package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func projected7ColSpecs() []columnbatch.ColSpec {
	return []columnbatch.ColSpec{
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "tenant", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "trace_id", Type: columnbatch.TypeBytes},
		{Name: "body", Type: columnbatch.TypeBytes},
	}
}

func makeProjected7ColWideBatch(rows int) ([][]byte, *columnbatch.WideBatch) {
	specs := projected7ColSpecs()
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	nw := columnbatch.NullWords(rows)
	for i := range wb.Cols {
		wb.Cols[i].Rows = rows
		wb.Cols[i].Nulls = make([]uint64, nw)
	}
	wb.Cols[0].I64 = make([]int64, rows)
	wb.Cols[1].I64 = make([]int64, rows)
	wb.Cols[2].I64 = make([]int64, rows)
	wb.Cols[3].F64 = make([]float64, rows)
	wb.Cols[4].Refs = make([]uint64, rows)
	wb.Cols[5].Refs = make([]uint64, rows)
	wb.Cols[6].Refs = make([]uint64, rows)

	services := []string{"auth", "billing", "catalog", "gateway", "orders", "search"}
	statuses := []int64{200, 200, 201, 204, 404, 500}
	keys := make([][]byte, rows)
	keyArena := make([]byte, rows*8)

	// Deterministic pseudo-random table so text/body columns compress modestly
	// with LZ4 while staying large enough to span multiple overflow pages.
	var x uint64 = 0x9e3779b97f4a7c15
	next := func() uint64 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		return x
	}

	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789-_/"
	var traceBuf [48]byte
	var bodyBuf [96]byte
	for r := 0; r < rows; r++ {
		off := r * 8
		binary.BigEndian.PutUint64(keyArena[off:off+8], uint64(r+1))
		keys[r] = keyArena[off : off+8 : off+8]

		wb.Cols[0].I64[r] = 1_700_000_000_000 + int64(r)*17
		wb.Cols[1].I64[r] = int64(r % 256)
		wb.Cols[2].I64[r] = statuses[r%len(statuses)]
		wb.Cols[3].F64[r] = 1.25 + float64(r%1000)*0.125

		sv := services[r%len(services)]
		so := len(wb.Cols[4].Arena)
		wb.Cols[4].Arena = append(wb.Cols[4].Arena, sv...)
		wb.Cols[4].Refs[r] = columnbatch.PackRef(so, len(sv))

		copy(traceBuf[:6], "trace-")
		v := next()
		for i := 6; i < len(traceBuf); i++ {
			traceBuf[i] = alphabet[v%uint64(len(alphabet))]
			v = v*6364136223846793005 + 1442695040888963407
		}
		to := len(wb.Cols[5].Arena)
		wb.Cols[5].Arena = append(wb.Cols[5].Arena, traceBuf[:]...)
		wb.Cols[5].Refs[r] = columnbatch.PackRef(to, len(traceBuf))

		copy(bodyBuf[:8], "payload ")
		v = next()
		for i := 8; i < len(bodyBuf); i++ {
			bodyBuf[i] = alphabet[v%uint64(len(alphabet))]
			v = v*6364136223846793005 + 1442695040888963407
		}
		bo := len(wb.Cols[6].Arena)
		wb.Cols[6].Arena = append(wb.Cols[6].Arena, bodyBuf[:]...)
		wb.Cols[6].Refs[r] = columnbatch.PackRef(bo, len(bodyBuf))
	}
	wb.Rows = rows
	return keys, &wb
}

func makeWideColsBatch(cols, rows int) ([][]byte, []columnbatch.ColSpec, *columnbatch.WideBatch) {
	specs := make([]columnbatch.ColSpec, cols)
	for c := range cols {
		specs[c] = columnbatch.ColSpec{
			Name: fmt.Sprintf("c%02d", c),
			Type: columnbatch.TypeBytes,
		}
	}
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	nw := columnbatch.NullWords(rows)
	var x uint64 = 0x517cc1b727220a95
	var buf [32]byte
	for c := range cols {
		wb.Cols[c].Rows = rows
		wb.Cols[c].Nulls = make([]uint64, nw)
		wb.Cols[c].Refs = make([]uint64, rows)
		for r := range rows {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			for i := range buf {
				buf[i] = 'a' + byte((x>>uint(i&31))%26)
			}
			ao := len(wb.Cols[c].Arena)
			wb.Cols[c].Arena = append(wb.Cols[c].Arena, buf[:]...)
			wb.Cols[c].Refs[r] = columnbatch.PackRef(ao, len(buf))
		}
	}
	wb.Rows = rows
	keys := make([][]byte, rows)
	keyArena := make([]byte, rows*8)
	for r := range rows {
		off := r * 8
		binary.BigEndian.PutUint64(keyArena[off:off+8], uint64(r+1))
		keys[r] = keyArena[off : off+8 : off+8]
	}
	return keys, specs, &wb
}

func TestMaterializeProjectedStripeIntoInline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "inline.vjc")
	f := openTestFile(t, path)
	defer f.Close()
	tbl, err := Create(f, Options{
		ColumnarCols: projected7ColSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer tbl.Close()
	keys, wb := makeProjected7ColWideBatch(64)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	var sc ColumnarRawScanScratch
	var saw bool
	if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
		saw = true
		if v.HasStripeOverflow() {
			t.Fatal("expected inline stripe for 64 rows")
		}
		full, err := v.MaterializeStripeInto(nil)
		if err != nil {
			return err
		}
		proj, err := v.MaterializeProjectedStripeInto(nil, 1<<0)
		if err != nil {
			return err
		}
		if len(full) != len(proj) || &full[0] != &proj[0] {
			return fmt.Errorf("inline projected read copied instead of returning zero-copy slice")
		}
		return nil
	}); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !saw {
		t.Fatal("no blocks scanned")
	}
	allocs := testing.AllocsPerRun(50, func() {
		_ = snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
			_, err := v.MaterializeProjectedStripeInto(nil, 1<<0)
			return err
		})
	})
	if allocs != 0 {
		t.Fatalf("inline MaterializeProjectedStripeInto allocs=%.2f, want 0", allocs)
	}
}

func assertDecodedColsMatch(t *testing.T, fullVS, projVS *columnbatch.VerifiedStripe, mask uint64, totalCols, rows int) {
	t.Helper()
	var cols []int
	for m := mask; m != 0; m &= m - 1 {
		cols = append(cols, bits.TrailingZeros64(m))
	}
	bFull := columnbatch.GetBatch()
	bProj := columnbatch.GetBatch()
	defer columnbatch.PutBatch(bFull)
	defer columnbatch.PutBatch(bProj)
	var scA, scB columnbatch.CompressedOpScratch
	for start := 0; start < rows; start += columnbatch.MaxBatchRows {
		n := min(columnbatch.MaxBatchRows, rows-start)
		if err := fullVS.DecodeWideChunkWithScratchInto(bFull, start, n, cols, &scA); err != nil {
			t.Fatalf("full decode start=%d: %v", start, err)
		}
		if err := projVS.DecodeWideChunkWithScratchInto(bProj, start, n, cols, &scB); err != nil {
			t.Fatalf("proj decode start=%d: %v", start, err)
		}
		for slot := range cols {
			cf, cp := &bFull.Cols[slot], &bProj.Cols[slot]
			if cf.Type != cp.Type || cf.Rows != cp.Rows {
				t.Fatalf("col %d meta mismatch", cols[slot])
			}
			for r := range n {
				if cf.IsNull(r) != cp.IsNull(r) {
					t.Fatalf("col %d row %d null mismatch", cols[slot], start+r)
				}
				if cf.IsNull(r) {
					continue
				}
				switch cf.Type {
				case columnbatch.TypeInt64:
					if cf.I64[r] != cp.I64[r] {
						t.Fatalf("col %d row %d i64 mismatch: %d vs %d", cols[slot], start+r, cp.I64[r], cf.I64[r])
					}
				case columnbatch.TypeFloat64:
					if cf.F64[r] != cp.F64[r] {
						t.Fatalf("col %d row %d f64 mismatch: %v vs %v", cols[slot], start+r, cp.F64[r], cf.F64[r])
					}
				case columnbatch.TypeBytes:
					if !bytes.Equal(cf.Bytes(r), cp.Bytes(r)) {
						t.Fatalf("col %d row %d bytes mismatch", cols[slot], start+r)
					}
				}
			}
		}
	}
	// Every unprojected column must fail closed with ErrColUnverified.
	for c := range totalCols {
		if mask&(uint64(1)<<uint(c)) != 0 {
			continue
		}
		err := projVS.DecodeWideChunkWithScratchInto(bProj, 0, min(8, rows), []int{c}, &scB)
		if !errors.Is(err, columnbatch.ErrColUnverified) {
			t.Fatalf("unprojected col %d decode err=%v, want ErrColUnverified", c, err)
		}
	}
}

func TestMaterializeProjectedStripeIntoOverflowParityAndSkip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "proj_overflow.vjc")
	f := openTestFile(t, path)
	tbl, err := Create(f, Options{
		ColumnarCols: projected7ColSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	const rows = 8192
	keys, wb := makeProjected7ColWideBatch(rows)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, []int{4, 6}); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	verifySnap := func(label string, snap *Snapshot) {
		t.Helper()
		var sc ColumnarRawScanScratch
		var fullBuf, projBuf []byte
		var blocks int
		if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
			blocks++
			if !v.HasStripeOverflow() {
				return fmt.Errorf("%s: expected overflow stripe", label)
			}
			var err error
			fullBuf, err = v.MaterializeStripeInto(fullBuf)
			if err != nil {
				return err
			}
			var fullVS columnbatch.VerifiedStripe
			if err := columnbatch.OpenVerifiedStripe(fullBuf, &fullVS); err != nil {
				return err
			}
			allMask := (uint64(1) << uint(v.Cols())) - 1

			masks := []struct {
				name      string
				mask      uint64
				wantSkip  bool
				wantExact bool
			}{
				{name: "col0", mask: 1 << 0, wantSkip: true},
				{name: "col3", mask: 1 << 3, wantSkip: true},
				{name: "col4", mask: 1 << 4, wantSkip: true},
				{name: "col6", mask: 1 << 6, wantSkip: true},
				{name: "cols0_5", mask: (1 << 0) | (1 << 5), wantSkip: true},
				{name: "cols2_3_4", mask: (1 << 2) | (1 << 3) | (1 << 4), wantSkip: true},
				{name: "mask0_fallback", mask: 0, wantExact: true},
				{name: "all_fallback", mask: allMask, wantExact: true},
				{name: "oob_fallback", mask: 1 << 7, wantExact: true},
			}
			for _, tc := range masks {
				// Poison projBuf to confirm skipped ranges are never read by OpenProjectedStripeMask.
				if len(projBuf) < len(fullBuf) {
					projBuf = make([]byte, len(fullBuf))
				}
				projBuf = projBuf[:len(fullBuf)]
				for i := range projBuf {
					projBuf[i] = 0xAA
				}
				out, pages, skipped, pErr := v.table.appendColumnarProjectedOverflowChainWithWindow(
					projBuf, v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(),
					tc.mask, v.state, v.readWin, v.durableGen,
				)
				if pErr != nil {
					return fmt.Errorf("%s/%s: %w", label, tc.name, pErr)
				}
				projBuf = out
				if tc.wantSkip && skipped == 0 {
					return fmt.Errorf("%s/%s: expected skipped>0 (pages=%d)", label, tc.name, pages)
				}
				if tc.wantExact {
					if skipped != 0 {
						return fmt.Errorf("%s/%s: expected skipped=0 on fallback, got %d", label, tc.name, skipped)
					}
					if !bytes.Equal(projBuf, fullBuf) {
						return fmt.Errorf("%s/%s: fallback bytes differ from full stripe", label, tc.name)
					}
					continue
				}
				// Verify public wrapper as well.
				for i := range projBuf {
					projBuf[i] = 0x55
				}
				projBuf, pErr = v.MaterializeProjectedStripeInto(projBuf, tc.mask)
				if pErr != nil {
					return fmt.Errorf("%s/%s MaterializeProjectedStripeInto: %w", label, tc.name, pErr)
				}
				var projVS columnbatch.VerifiedStripe
				if err := columnbatch.OpenProjectedStripeMask(projBuf, tc.mask, &projVS); err != nil {
					return fmt.Errorf("%s/%s OpenProjectedStripeMask: %w", label, tc.name, err)
				}
				assertDecodedColsMatch(t, &fullVS, &projVS, tc.mask, v.Cols(), v.Rows())
			}

			// Warm 0-alloc check on strict single-column projection.
			projBuf, err = v.MaterializeProjectedStripeInto(projBuf, 1<<0)
			if err != nil {
				return err
			}
			allocs := testing.AllocsPerRun(50, func() {
				var aErr error
				projBuf, aErr = v.MaterializeProjectedStripeInto(projBuf, 1<<0)
				if aErr != nil {
					t.Fatalf("%s: warm call failed: %v", label, aErr)
				}
			})
			if allocs != 0 {
				return fmt.Errorf("%s: warm MaterializeProjectedStripeInto allocs=%.2f, want 0", label, allocs)
			}
			return nil
		}); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if blocks != 1 {
			t.Fatalf("%s: blocks=%d want 1", label, blocks)
		}
	}

	// Verify PageCache path before close/reopen.
	var snap1 Snapshot
	if err := tbl.SnapshotInto(&snap1); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	verifySnap("pagecache", &snap1)
	snap1.Close()

	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	// Reopen and verify durable mmap path.
	rf := openTestFile(t, path)
	defer rf.Close()
	reopened, err := Open(rf, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer reopened.Close()
	var snap2 Snapshot
	if err := reopened.SnapshotInto(&snap2); err != nil {
		t.Fatalf("SnapshotInto reopen: %v", err)
	}
	defer snap2.Close()
	verifySnap("mmap", &snap2)
}

func TestMaterializeProjectedStripeIntoWide65ColsFallback(t *testing.T) {
	const cols = 65
	const rows = 2048
	keys, specs, wb := makeWideColsBatch(cols, rows)
	dir := t.TempDir()
	path := filepath.Join(dir, "wide65.vjc")
	f := openTestFile(t, path)
	defer f.Close()
	tbl, err := Create(f, Options{
		ColumnarCols: specs,
		Durability:   DurabilitySync,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer tbl.Close()
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	var sc ColumnarRawScanScratch
	var fullBuf, projBuf []byte
	if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
		if !v.HasStripeOverflow() {
			t.Fatal("expected overflow stripe for 65-col batch")
		}
		var err error
		fullBuf, err = v.MaterializeStripeInto(fullBuf)
		if err != nil {
			return err
		}
		projBuf, err = v.MaterializeProjectedStripeInto(projBuf, 1<<0)
		if err != nil {
			return err
		}
		if !bytes.Equal(fullBuf, projBuf) {
			t.Fatal("expected exact full fallback for >64 cols")
		}
		return nil
	}); err != nil {
		t.Fatalf("scan: %v", err)
	}
}

func TestMaterializeProjectedStripeIntoCorruptionFailsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "corrupt_proj.vjc")
	f0 := openTestFile(t, path)
	tbl, err := Create(f0, Options{
		ColumnarCols: projected7ColSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		f0.Close()
		t.Fatalf("Create: %v", err)
	}
	keys, wb := makeProjected7ColWideBatch(8192)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, []int{4, 6}); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	// Collect the last overflow page ref (which is strictly skipped when colMask == 1<<0).
	var lastRef storeio.PageRef
	var totalPages int
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	if err := snap.ScanColumnarRawStripesInto(nil, func(v *ColumnarRawBlockView) error {
		if !v.HasStripeOverflow() {
			return errors.New("expected overflow stripe")
		}
		ref := v.wide.StripeOverflowHead()
		for ref != (storeio.PageRef{}) {
			totalPages++
			lastRef = ref
			lease, err := v.table.cache.Acquire(ref)
			if err != nil {
				return err
			}
			piece, err := storeio.PeekAdmittedCachedOverflowPage(
				lease.Header(), lease.Payload(),
				v.state.fileEnd, v.state.root.NextLogicalID, uint32(v.table.options.PageSize),
			)
			lease.Release()
			if err != nil {
				return err
			}
			ref = piece.Header().Next
		}
		return nil
	}); err != nil {
		snap.Close()
		t.Fatalf("collect overflow chain: %v", err)
	}
	snap.Close()
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f0.Close()
	if totalPages < 3 {
		t.Fatalf("expected >=3 overflow pages, got %d", totalPages)
	}

	// Corrupt a byte inside the LAST (skipped) overflow page in place so the
	// table's sidecar journal matches cleanly on reopen.
	origData, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	corruptData := slices.Clone(origData)
	corruptOff := int(lastRef.Offset) + storeio.PageHeaderSize + storeio.OverflowPagePayloadHeaderSize + 4
	corruptData[corruptOff] ^= 0xFF
	if err := os.WriteFile(path, corruptData, 0o600); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	rf := openTestFile(t, path)
	reopened, err := Open(rf, Options{})
	if err != nil {
		rf.Close()
		t.Fatalf("Open corrupt: %v", err)
	}
	var snap2 Snapshot
	if err := reopened.SnapshotInto(&snap2); err != nil {
		reopened.Close()
		rf.Close()
		t.Fatalf("SnapshotInto corrupt: %v", err)
	}
	err = snap2.ScanColumnarRawStripesInto(nil, func(v *ColumnarRawBlockView) error {
		_, mErr := v.MaterializeProjectedStripeInto(nil, 1<<0)
		return mErr
	})
	if err == nil {
		snap2.Close()
		reopened.Close()
		rf.Close()
		t.Fatal("expected corruption in skipped overflow page to fail closed (PageCache path)")
	}
	mmapErr := snap2.ScanColumnarRawStripesInto(nil, func(v *ColumnarRawBlockView) error {
		if v.readWin == nil {
			return errors.New("expected active MmapReadWindow on reopened table")
		}
		_, _, _, mErr := v.table.appendColumnarProjectedOverflowChainWithWindow(
			nil, v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), 1<<0, v.state, v.readWin, v.durableGen,
		)
		return mErr
	})
	snap2.Close()
	reopened.Close()
	rf.Close()
	if !errors.Is(mmapErr, storeio.ErrPageCorrupt) {
		t.Fatalf("expected ErrPageCorrupt on skipped overflow page (mmap path), got %v", mmapErr)
	}

	// Truncate the last overflow page from the file -> must fail closed.
	if err := os.WriteFile(path, origData[:lastRef.Offset], 0o600); err != nil {
		t.Fatalf("WriteFile trunc: %v", err)
	}
	tf := openTestFile(t, path)
	treopen, err := Open(tf, Options{})
	if err == nil {
		var snap3 Snapshot
		if sErr := treopen.SnapshotInto(&snap3); sErr == nil {
			err = snap3.ScanColumnarRawStripesInto(nil, func(v *ColumnarRawBlockView) error {
				_, mErr := v.MaterializeProjectedStripeInto(nil, 1<<0)
				return mErr
			})
			snap3.Close()
		} else {
			err = sErr
		}
		treopen.Close()
	}
	tf.Close()
	if err == nil {
		t.Fatal("expected truncated overflow chain to fail closed")
	}
}

func TestParseProjectedStripeIntervalsEdgeCases(t *testing.T) {
	var intervals [65]projectedByteSpan
	if _, ok := parseProjectedStripeIntervals([]byte("BADMAGIC01234567"), 100, 1, &intervals); ok {
		t.Fatal("expected invalid header to return false")
	}
	if _, ok := parseProjectedStripeIntervals(make([]byte, 4), 100, 1, &intervals); ok {
		t.Fatal("expected short header to return false")
	}
}

func BenchmarkMaterializeProjectedOverflow7Col(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "bench_proj.vjc")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		b.Fatalf("OpenFile: %v", err)
	}
	tbl, err := Create(f, Options{
		ColumnarCols: projected7ColSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		f.Close()
		b.Fatalf("Create: %v", err)
	}
	const rows = 16384
	keys, wb := makeProjected7ColWideBatch(rows)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, []int{4, 6}); err != nil {
		b.Fatalf("PutColumnarWideBatch: %v", err)
	}
	if err := tbl.Close(); err != nil {
		b.Fatalf("Close: %v", err)
	}
	f.Close()

	rf, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		b.Fatalf("OpenFile ro: %v", err)
	}
	defer rf.Close()
	reopened, err := Open(rf, Options{})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer reopened.Close()
	var snap Snapshot
	if err := reopened.SnapshotInto(&snap); err != nil {
		b.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	var sc ColumnarRawScanScratch
	var buf []byte
	var pagesTotal, skippedCol0, skippedCol3 int
	if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
		var err error
		buf, pagesTotal, skippedCol0, err = v.table.appendColumnarProjectedOverflowChainWithWindow(
			buf, v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), 1<<0, v.state, v.readWin, v.durableGen,
		)
		if err != nil {
			return err
		}
		_, _, skippedCol3, err = v.table.appendColumnarProjectedOverflowChainWithWindow(
			buf, v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), 1<<3, v.state, v.readWin, v.durableGen,
		)
		return err
	}); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.Run("Full", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(pagesTotal), "pages")
		b.ReportMetric(0, "skipped")
		for i := 0; i < b.N; i++ {
			if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
				var err error
				buf, err = v.MaterializeStripeInto(buf)
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Projected_Col0", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(pagesTotal), "pages")
		b.ReportMetric(float64(skippedCol0), "skipped")
		for i := 0; i < b.N; i++ {
			if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
				var err error
				buf, err = v.MaterializeProjectedStripeInto(buf, 1<<0)
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Projected_Col3", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(pagesTotal), "pages")
		b.ReportMetric(float64(skippedCol3), "skipped")
		for i := 0; i < b.N; i++ {
			if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
				var err error
				buf, err = v.MaterializeProjectedStripeInto(buf, 1<<3)
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Projected_Col0_Mmap", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(pagesTotal), "pages")
		b.ReportMetric(float64(skippedCol0), "skipped")
		for i := 0; i < b.N; i++ {
			if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
				var err error
				buf, _, _, err = v.table.appendColumnarProjectedOverflowChainWithWindow(
					buf, v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), 1<<0, v.state, v.readWin, v.durableGen,
				)
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Full_PageCache", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(pagesTotal), "pages")
		b.ReportMetric(0, "skipped")
		for i := 0; i < b.N; i++ {
			if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
				var err error
				buf, err = v.table.appendColumnarOverflowChainWithWindow(
					buf[:0], v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), v.state, nil, 0,
				)
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
