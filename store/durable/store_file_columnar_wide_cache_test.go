package durable

import (
	"bytes"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibekit/orderedkey"
)

func buildWideAllTypesCompositeTable(tb testing.TB, rows int) (*Table, []columnbatch.ColSpec, [][]byte, [][]byte, func()) {
	tbl, specs, keys, prefixes, _, cleanup := buildWideAllTypesCompositeTableWithBatch(tb, rows)
	return tbl, specs, keys, prefixes, cleanup
}

func buildWideAllTypesCompositeTableWithBatch(tb testing.TB, rows int) (*Table, []columnbatch.ColSpec, [][]byte, [][]byte, *columnbatch.WideBatch, func()) {
	tb.Helper()
	path := tb.TempDir() + "/wide_all_types.vjc"
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		tb.Fatal(err)
	}

	specs := []columnbatch.ColSpec{
		{Name: "tenant_id", Type: columnbatch.TypeInt64},
		{Name: "u1", Type: columnbatch.TypeBytes},
		{Name: "u2", Type: columnbatch.TypeBytes},
		{Name: "score", Type: columnbatch.TypeFloat64},
		{Name: "active", Type: columnbatch.TypeBool},
		{Name: "amount", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "payload", Type: columnbatch.TypeBytes},
		{Name: "dyn", Type: columnbatch.TypeDynamic},
	}

	tbl, err := Create(f, Options{
		ColumnarCols: specs,
		Durability:   DurabilitySync,
	})
	if err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}

	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	nw := columnbatch.NullWords(rows)
	for c := range wb.Cols {
		wb.Cols[c].Rows = rows
		wb.Cols[c].Nulls = make([]uint64, nw)
		switch specs[c].Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			wb.Cols[c].I64 = make([]int64, rows)
		case columnbatch.TypeFloat64:
			wb.Cols[c].F64 = make([]float64, rows)
		case columnbatch.TypeBool:
			wb.Cols[c].Bools = make([]uint64, nw)
		case columnbatch.TypeBytes:
			wb.Cols[c].Refs = make([]uint64, rows)
		case columnbatch.TypeDynamic:
			wb.Cols[c].Kinds = make([]uint8, rows)
			wb.Cols[c].Words = make([]uint64, rows)
		}
	}

	keys := make([][]byte, rows)
	prefixes := make([][]byte, (rows+9)/10)
	var kbuf [128]byte
	setStr := func(c, r int, s string) {
		off := len(wb.Cols[c].Arena)
		wb.Cols[c].Arena = append(wb.Cols[c].Arena, s...)
		wb.Cols[c].Refs[r] = columnbatch.PackRef(off, len(s))
	}
	for i := range rows {
		// Group 10 rows per (tenant_id, u1) prefix so prefix scans yield 10 rows.
		group := i / 10
		tid := int64(group / 64)
		u1 := fmt.Sprintf("%08x-%04x-4%03x-8%03x-%012x", group, (group*31)&0xffff, (group*17)&0xfff, (group*13)&0xfff, uint64(group)*0x9e3779b97f4a&0xffffffffffff)
		u2 := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", i, (i*53)&0xffff, (i*23)&0xfff, (i*7)&0xfff, uint64(i)*0xbf58476d1ce4&0xffffffffffff)

		k := orderedkey.AppendInt64Ascending(kbuf[:0], tid)
		k, _ = orderedkey.AppendString(k, []byte(u1), orderedkey.Ascending)
		if i%10 == 0 {
			pc := make([]byte, len(k))
			copy(pc, k)
			prefixes[group] = pc
		}
		k, _ = orderedkey.AppendString(k, []byte(u2), orderedkey.Ascending)
		kc := make([]byte, len(k))
		copy(kc, k)
		keys[i] = kc

		wb.Cols[0].I64[i] = tid
		setStr(1, i, u1)
		setStr(2, i, u2)

		if i%17 == 0 {
			wb.Cols[3].SetNull(i)
		} else {
			wb.Cols[3].F64[i] = float64(i) * 1.25
		}

		if i%19 == 0 {
			wb.Cols[4].SetNull(i)
		} else if i%2 == 0 {
			wb.Cols[4].Bools[i>>6] |= uint64(1) << uint(i&63)
		}

		if i%23 == 0 {
			wb.Cols[5].SetNull(i)
		} else {
			wb.Cols[5].I64[i] = int64(i)*100 + 42
		}

		if i%13 == 0 {
			wb.Cols[6].SetNull(i)
		} else {
			setStr(6, i, fmt.Sprintf("row-%06d-payload-%d", i, i%29))
		}

		switch i % 6 {
		case 0:
			wb.Cols[7].SetNull(i)
			wb.Cols[7].Kinds[i] = uint8(columnbatch.DynNull)
		case 1:
			wb.Cols[7].Kinds[i] = uint8(columnbatch.DynBool)
			if i%12 == 1 {
				wb.Cols[7].Words[i] = 1
			}
		case 2:
			wb.Cols[7].Kinds[i] = uint8(columnbatch.DynInt64)
			wb.Cols[7].Words[i] = uint64(int64(i)*-7 + 3)
		case 3:
			wb.Cols[7].Kinds[i] = uint8(columnbatch.DynFloat64)
			fval := float64(i) * 0.5
			wb.Cols[7].Words[i] = uint64(i) // overwritten below with bits
			_ = fval
			var tmp [1]columnbatch.Column
			tmp[0].Type = columnbatch.TypeDynamic
			tmp[0].AppendDynamicFloat64(float64(i) * 0.5)
			wb.Cols[7].Words[i] = tmp[0].Words[0]
		case 4:
			s := fmt.Sprintf("dyn-str-%06d", i)
			off := len(wb.Cols[7].Arena)
			wb.Cols[7].Arena = append(wb.Cols[7].Arena, s...)
			wb.Cols[7].Kinds[i] = uint8(columnbatch.DynBytes)
			wb.Cols[7].Words[i] = columnbatch.PackRef(off, len(s))
		case 5:
			s := fmt.Sprintf(`{"k":%d}`, i)
			off := len(wb.Cols[7].Arena)
			wb.Cols[7].Arena = append(wb.Cols[7].Arena, s...)
			wb.Cols[7].Kinds[i] = uint8(columnbatch.DynJSON)
			wb.Cols[7].Words[i] = columnbatch.PackRef(off, len(s))
		}
	}
	wb.Rows = rows
	if err := tbl.PutColumnarWideBatch(keys, &wb, nil, nil); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		tb.Fatalf("PutColumnarWideBatch: %v", err)
	}
	cleanup := func() {
		_ = tbl.Close()
		_ = f.Close()
	}
	return tbl, specs, keys, prefixes, &wb, cleanup
}

func assertWideRowMatches(t *testing.T, batch *columnbatch.Batch, dstRow, expectIdx int) {
	t.Helper()
	wantTID := int64((expectIdx / 10) / 64)
	if got := batch.Cols[0].Int64(dstRow); got != wantTID {
		t.Fatalf("row %d col 0 (tid): got %d want %d", expectIdx, got, wantTID)
	}
	if expectIdx%17 == 0 {
		if !batch.Cols[3].IsNull(dstRow) {
			t.Fatalf("row %d col 3: expected NULL", expectIdx)
		}
	} else {
		if batch.Cols[3].IsNull(dstRow) {
			t.Fatalf("row %d col 3: unexpected NULL", expectIdx)
		}
		if got, want := batch.Cols[3].Float64(dstRow), float64(expectIdx)*1.25; got != want {
			t.Fatalf("row %d col 3: got %v want %v", expectIdx, got, want)
		}
	}
	if expectIdx%19 == 0 {
		if !batch.Cols[4].IsNull(dstRow) {
			t.Fatalf("row %d col 4: expected NULL", expectIdx)
		}
	} else {
		if batch.Cols[4].IsNull(dstRow) {
			t.Fatalf("row %d col 4: unexpected NULL", expectIdx)
		}
		if got, want := batch.Cols[4].Bool(dstRow), expectIdx%2 == 0; got != want {
			t.Fatalf("row %d col 4: got %v want %v", expectIdx, got, want)
		}
	}
	if expectIdx%23 == 0 {
		if !batch.Cols[5].IsNull(dstRow) {
			t.Fatalf("row %d col 5: expected NULL", expectIdx)
		}
	} else {
		if batch.Cols[5].IsNull(dstRow) {
			t.Fatalf("row %d col 5: unexpected NULL", expectIdx)
		}
		if got, want := batch.Cols[5].Int64(dstRow), int64(expectIdx)*100+42; got != want {
			t.Fatalf("row %d col 5: got %d want %d", expectIdx, got, want)
		}
	}
	if expectIdx%13 == 0 {
		if !batch.Cols[6].IsNull(dstRow) {
			t.Fatalf("row %d col 6: expected NULL", expectIdx)
		}
	} else {
		if batch.Cols[6].IsNull(dstRow) {
			t.Fatalf("row %d col 6: unexpected NULL", expectIdx)
		}
		want := fmt.Sprintf("row-%06d-payload-%d", expectIdx, expectIdx%29)
		if got := string(batch.Cols[6].Bytes(dstRow)); got != want {
			t.Fatalf("row %d col 6: got %q want %q", expectIdx, got, want)
		}
	}
	col7 := &batch.Cols[7]
	switch expectIdx % 6 {
	case 0:
		if !col7.IsNull(dstRow) || col7.DynamicKindAt(dstRow) != columnbatch.DynNull {
			t.Fatalf("row %d col 7: expected DynNull", expectIdx)
		}
	case 1:
		if col7.DynamicKindAt(dstRow) != columnbatch.DynBool || col7.DynamicBool(dstRow) != (expectIdx%12 == 1) {
			t.Fatalf("row %d col 7: bool mismatch", expectIdx)
		}
	case 2:
		if col7.DynamicKindAt(dstRow) != columnbatch.DynInt64 || col7.DynamicInt64(dstRow) != int64(expectIdx)*-7+3 {
			t.Fatalf("row %d col 7: int64 mismatch", expectIdx)
		}
	case 3:
		if col7.DynamicKindAt(dstRow) != columnbatch.DynFloat64 || col7.DynamicFloat64(dstRow) != float64(expectIdx)*0.5 {
			t.Fatalf("row %d col 7: float64 mismatch", expectIdx)
		}
	case 4:
		want := fmt.Sprintf("dyn-str-%06d", expectIdx)
		if col7.DynamicKindAt(dstRow) != columnbatch.DynBytes || string(col7.DynamicBytes(dstRow)) != want {
			t.Fatalf("row %d col 7: bytes mismatch got %q want %q", expectIdx, string(col7.DynamicBytes(dstRow)), want)
		}
	case 5:
		want := fmt.Sprintf(`{"k":%d}`, expectIdx)
		if col7.DynamicKindAt(dstRow) != columnbatch.DynJSON || string(col7.DynamicBytes(dstRow)) != want {
			t.Fatalf("row %d col 7: json mismatch got %q want %q", expectIdx, string(col7.DynamicBytes(dstRow)), want)
		}
	}
}

func prefixUpperBound(prefix []byte) []byte {
	out := make([]byte, len(prefix))
	copy(out, prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func TestWideCachePointLookupAllTypesAndConcurrency(t *testing.T) {
	const rows = 50_000
	tbl, specs, keys, _, cleanup := buildWideAllTypesCompositeTable(t, rows)
	defer cleanup()

	allCols := make([]int, len(specs))
	for i := range allCols {
		allCols[i] = i
	}
	proj := []int{0, 3, 4, 5, 6, 7}

	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)

	checkRows := []int{0, 1, 15, 16, 17, 63, 64, 65, 4095, 4096, 4097, 8191, 8192, 25000, 49998, 49999}
	// Run twice per row: first populates cache (cold miss), second hits cache (warm hit).
	for pass := range 2 {
		for _, idx := range checkRows {
			ok, err := tbl.GetColumnarInto(keys[idx], nil, dst)
			if err != nil || !ok || dst.Rows != 1 || len(dst.Cols) != len(specs) {
				t.Fatalf("pass %d nil-cols(%d): ok=%v rows=%d cols=%d err=%v", pass, idx, ok, dst.Rows, len(dst.Cols), err)
			}
			assertWideRowMatches(t, dst, 0, idx)

			ok, err = tbl.GetColumnarInto(keys[idx], allCols, dst)
			if err != nil || !ok || dst.Rows != 1 || len(dst.Cols) != len(specs) {
				t.Fatalf("pass %d all-cols(%d): ok=%v rows=%d cols=%d err=%v", pass, idx, ok, dst.Rows, len(dst.Cols), err)
			}
			assertWideRowMatches(t, dst, 0, idx)

			ok, err = tbl.GetColumnarInto(keys[idx], proj, dst)
			if err != nil || !ok || dst.Rows != 1 || len(dst.Cols) != len(proj) {
				t.Fatalf("pass %d proj(%d): ok=%v rows=%d cols=%d err=%v", pass, idx, ok, dst.Rows, len(dst.Cols), err)
			}
			if dst.Cols[0].Int64(0) != int64((idx/10)/64) {
				t.Fatalf("pass %d proj(%d) col 0 mismatch", pass, idx)
			}
		}
	}

	// Authoritative misses: before first, between keys, after last.
	var kbuf [128]byte
	beforeFirst := orderedkey.AppendInt64Ascending(kbuf[:0], -1)
	afterLast := orderedkey.AppendInt64Ascending(kbuf[:0], 999999)
	between := make([]byte, len(keys[25000])+1)
	copy(between, keys[25000])
	between[len(between)-1] = 0x7f
	for _, mk := range [][]byte{beforeFirst, between, afterLast} {
		if ok, err := tbl.GetColumnarInto(mk, proj, dst); err != nil || ok {
			t.Fatalf("miss(%x): ok=%v err=%v", mk, ok, err)
		}
	}

	// Empty projection existence check.
	if ok, err := tbl.GetColumnarInto(keys[25000], []int{}, dst); err != nil || !ok || dst.Rows != 1 || len(dst.Cols) != 0 {
		t.Fatalf("empty proj: ok=%v rows=%d cols=%d err=%v", ok, dst.Rows, len(dst.Cols), err)
	}

	// Warm 0 allocs/op check.
	if !raceDetectorEnabled {
		if ok, err := tbl.GetColumnarInto(keys[25000], proj, dst); err != nil || !ok {
			t.Fatalf("warmup proj: ok=%v err=%v", ok, err)
		}
		allocs := testing.AllocsPerRun(500, func() {
			ok, err := tbl.GetColumnarInto(keys[25000], proj, dst)
			if err != nil || !ok {
				t.Fatalf("hot proj: ok=%v err=%v", ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("wide cache projected point hit allocs = %.2f, want 0", allocs)
		}

		if ok, err := tbl.GetColumnarInto(keys[25000], nil, dst); err != nil || !ok {
			t.Fatalf("warmup all-cols: ok=%v err=%v", ok, err)
		}
		allocsAll := testing.AllocsPerRun(500, func() {
			ok, err := tbl.GetColumnarInto(keys[25000], nil, dst)
			if err != nil || !ok {
				t.Fatalf("hot all-cols: ok=%v err=%v", ok, err)
			}
		})
		if allocsAll != 0 {
			t.Fatalf("wide cache all-cols point hit allocs = %.2f, want 0", allocsAll)
		}
	}

	// 16-goroutine concurrent lookup test (verified under -race).
	const workers = 16
	const iters = 250
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ldst := columnbatch.GetBatch()
			defer columnbatch.PutBatch(ldst)
			for i := range iters {
				idx := (id*313 + i*97) % rows
				ok, err := tbl.GetColumnarInto(keys[idx], nil, ldst)
				if err != nil || !ok || ldst.Rows != 1 {
					errCh <- fmt.Errorf("worker %d iter %d row %d: ok=%v rows=%d err=%v", id, i, idx, ok, ldst.Rows, err)
					return
				}
				if ldst.Cols[0].Int64(0) != int64((idx/10)/64) {
					errCh <- fmt.Errorf("worker %d iter %d row %d: tid mismatch", id, i, idx)
					return
				}
				if idx%13 != 0 {
					want := fmt.Sprintf("row-%06d-payload-%d", idx, idx%29)
					if got := string(ldst.Cols[6].Bytes(0)); got != want {
						errCh <- fmt.Errorf("worker %d iter %d row %d: payload got %q want %q", id, i, idx, got, want)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestWideCachePrefixRange10Rows(t *testing.T) {
	const rows = 50_000
	tbl, _, keys, prefixes, cleanup := buildWideAllTypesCompositeTable(t, rows)
	defer cleanup()

	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var kbuf ColumnarKeys

	// Include group 409 (rows 4090..4099) and group 2500 (rows 25000..25009).
	for _, group := range []int{0, 1, 409, 410, 2500, 4999} {
		lo := prefixes[group]
		hi := prefixUpperBound(lo)
		for pass := range 2 {
			got := 0
			err := tbl.ScanColumnarRangeInto(lo, hi, false, nil, dst, nil, func(b *columnbatch.Batch, startRow, endRow int) error {
				for r := startRow; r < endRow; r++ {
					assertWideRowMatches(t, b, r, group*10+got)
					got++
				}
				return nil
			})
			if err != nil {
				t.Fatalf("pass %d group %d: %v", pass, group, err)
			}
			if got != 10 {
				t.Fatalf("pass %d group %d: got %d rows, want 10", pass, group, got)
			}
		}

		// With keys populated.
		gotKeys := 0
		err := tbl.ScanColumnarRangeInto(lo, hi, false, nil, dst, &kbuf, func(b *columnbatch.Batch, startRow, endRow int) error {
			for r := startRow; r < endRow; r++ {
				wantIdx := group*10 + gotKeys
				if !bytes.Equal(kbuf.Keys[r], keys[wantIdx]) {
					return fmt.Errorf("group %d row %d key mismatch", group, gotKeys)
				}
				assertWideRowMatches(t, b, r, wantIdx)
				gotKeys++
			}
			return nil
		})
		if err != nil || gotKeys != 10 {
			t.Fatalf("group %d with keys: got %d err=%v", group, gotKeys, err)
		}
	}

	// Cross-chunk range spanning chunk 0 and chunk 1 (rows 4094..4104).
	crossGot := 0
	err := tbl.ScanColumnarRangeInto(keys[4094], keys[4104], false, nil, dst, nil, func(b *columnbatch.Batch, startRow, endRow int) error {
		for r := startRow; r < endRow; r++ {
			assertWideRowMatches(t, b, r, 4094+crossGot)
			crossGot++
		}
		return nil
	})
	if err != nil || crossGot != 10 {
		t.Fatalf("cross-chunk range: got %d want 10 err=%v", crossGot, err)
	}

	// Exclusive lower bound.
	exclGot := 0
	err = tbl.ScanColumnarRangeInto(keys[25000], keys[25005], true, nil, dst, nil, func(b *columnbatch.Batch, startRow, endRow int) error {
		for r := startRow; r < endRow; r++ {
			assertWideRowMatches(t, b, r, 25001+exclGot)
			exclGot++
		}
		return nil
	})
	if err != nil || exclGot != 4 {
		t.Fatalf("exclusive lower bound: got %d want 4 err=%v", exclGot, err)
	}

	// Warm 0 allocs/op check on 10-row composite-PK prefix scan.
	if !raceDetectorEnabled {
		lo := prefixes[2500]
		hi := prefixUpperBound(lo)
		run := func() {
			got := 0
			err := tbl.ScanColumnarRangeInto(lo, hi, false, []int{0, 3, 5, 6}, dst, nil, func(b *columnbatch.Batch, startRow, endRow int) error {
				got += endRow - startRow
				return nil
			})
			if err != nil || got != 10 {
				t.Fatalf("prefix scan: got %d err=%v", got, err)
			}
		}
		run()
		allocs := testing.AllocsPerRun(500, run)
		if allocs != 0 {
			t.Fatalf("wide cache 10-row prefix scan warm allocs = %.2f, want 0", allocs)
		}
	}
}

func TestWideCacheBudgetEvictionAndClose(t *testing.T) {
	const rows = 50_000
	tbl, _, keys, _, cleanup := buildWideAllTypesCompositeTable(t, rows)
	defer func() {
		cleanup()
	}()

	// Force a tight budget so reading across many chunks triggers FIFO eviction.
	const tightBudget = int64(256 << 10)
	atomic.StoreInt64(&tbl.wideCache.budget, tightBudget)

	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	proj := []int{0, 5}
	for chunk := range 12 {
		idx := chunk*4096 + 10
		if idx >= rows {
			break
		}
		ok, err := tbl.GetColumnarInto(keys[idx], proj, dst)
		if err != nil || !ok || dst.Rows != 1 {
			t.Fatalf("chunk %d row %d: ok=%v rows=%d err=%v", chunk, idx, ok, dst.Rows, err)
		}
		if got, want := dst.Cols[0].Int64(0), int64((idx/10)/64); got != want {
			t.Fatalf("chunk %d row %d: got %d want %d", chunk, idx, got, want)
		}
		if used := tbl.wideCache.currentUsedBytes(); used > tightBudget {
			t.Fatalf("wideCache usedBytes=%d exceeded budget=%d at chunk %d", used, tightBudget, chunk)
		}
	}

	// Re-read early chunk (evicted) and verify exact result.
	ok, err := tbl.GetColumnarInto(keys[10], proj, dst)
	if err != nil || !ok || dst.Rows != 1 || dst.Cols[0].Int64(0) != 0 {
		t.Fatalf("post-eviction read: ok=%v rows=%d err=%v", ok, dst.Rows, err)
	}

	// Close clears the cache and overflowDir slots.
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if used := tbl.wideCache.currentUsedBytes(); used != 0 {
		t.Fatalf("wideCache usedBytes=%d after Close, want 0", used)
	}
	for i := range tbl.overflowDir {
		if tbl.overflowDir[i].Load() != nil {
			t.Fatalf("overflowDir[%d] not cleared on Close", i)
		}
	}
}

func TestWideCacheMutationInvalidationAndSnapshotIsolation(t *testing.T) {
	const rows = 50_000
	tbl, _, keys, prefixes, wb, cleanup := buildWideAllTypesCompositeTableWithBatch(t, rows)
	defer cleanup()

	const targetIdx = 25000
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	proj := []int{0, 5, 6}

	// Pin an older snapshot before mutation.
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	// Warm cache on both table and snapshot.
	ok, err := tbl.GetColumnarInto(keys[targetIdx], proj, dst)
	if err != nil || !ok || dst.Cols[1].Int64(0) != int64(targetIdx)*100+42 {
		t.Fatalf("initial tbl lookup: ok=%v err=%v", ok, err)
	}
	ok, err = snap.GetColumnarInto(keys[targetIdx], proj, dst)
	if err != nil || !ok || dst.Cols[1].Int64(0) != int64(targetIdx)*100+42 {
		t.Fatalf("initial snap lookup: ok=%v err=%v", ok, err)
	}

	// Atomically replace the wide leaf via COW root swap (creates new sHead/kHead).
	wb.Cols[5].I64[targetIdx] = 7777777
	const newPayload = "updated-payload"
	off := len(wb.Cols[6].Arena)
	wb.Cols[6].Arena = append(wb.Cols[6].Arena, newPayload...)
	wb.Cols[6].Refs[targetIdx] = columnbatch.PackRef(off, len(newPayload))
	wb.Cols[6].ClearNull(targetIdx)
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatalf("PutColumnarWideBatch update: %v", err)
	}

	// Table must observe the NEW value (never stale cached value).
	ok, err = tbl.GetColumnarInto(keys[targetIdx], proj, dst)
	if err != nil || !ok || dst.Cols[1].Int64(0) != 7777777 || string(dst.Cols[2].Bytes(0)) != newPayload {
		t.Fatalf("post-update tbl lookup: ok=%v amount=%d payload=%q err=%v", ok, dst.Cols[1].Int64(0), string(dst.Cols[2].Bytes(0)), err)
	}

	// Older snapshot must still observe the OLD value.
	ok, err = snap.GetColumnarInto(keys[targetIdx], proj, dst)
	if err != nil || !ok || dst.Cols[1].Int64(0) != int64(targetIdx)*100+42 {
		t.Fatalf("post-update snap lookup: ok=%v amount=%d err=%v", ok, dst.Cols[1].Int64(0), err)
	}

	// Range scan parity across table vs snapshot.
	lo := prefixes[targetIdx/10]
	hi := prefixUpperBound(lo)
	var tblAmt, snapAmt int64
	if err := tbl.ScanColumnarRangeInto(lo, hi, false, proj, dst, nil, func(b *columnbatch.Batch, startRow, endRow int) error {
		if startRow < endRow {
			tblAmt = b.Cols[1].Int64(startRow)
		}
		return nil
	}); err != nil {
		t.Fatalf("post-update tbl range: %v", err)
	}
	if err := snap.ScanColumnarRangeInto(lo, hi, false, proj, dst, nil, func(b *columnbatch.Batch, startRow, endRow int) error {
		if startRow < endRow {
			snapAmt = b.Cols[1].Int64(startRow)
		}
		return nil
	}); err != nil {
		t.Fatalf("post-update snap range: %v", err)
	}
	if tblAmt != 7777777 || snapAmt != int64(targetIdx)*100+42 {
		t.Fatalf("range isolation mismatch: tbl=%d snap=%d", tblAmt, snapAmt)
	}
}

func BenchmarkWideLeafPointLookupHit(b *testing.B) {
	const rows = 50_000
	tbl, _, keys, _, cleanup := buildWideAllTypesCompositeTable(b, rows)
	defer cleanup()

	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	proj := []int{0, 3, 5, 6}
	target := keys[25000]
	if ok, err := tbl.GetColumnarInto(target, proj, dst); err != nil || !ok {
		b.Fatalf("warmup: ok=%v err=%v", ok, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		ok, err := tbl.GetColumnarInto(target, proj, dst)
		if err != nil || !ok {
			b.Fatalf("ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkWideLeafPointLookupMiss(b *testing.B) {
	const rows = 50_000
	tbl, _, keys, _, cleanup := buildWideAllTypesCompositeTable(b, rows)
	defer cleanup()

	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	proj := []int{0, 3, 5, 6}
	miss := make([]byte, len(keys[25000])+1)
	copy(miss, keys[25000])
	miss[len(miss)-1] = 0x7f
	if ok, err := tbl.GetColumnarInto(miss, proj, dst); err != nil || ok {
		b.Fatalf("warmup: ok=%v err=%v", ok, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		ok, err := tbl.GetColumnarInto(miss, proj, dst)
		if err != nil || ok {
			b.Fatalf("ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkWideLeafPrefixRange10Rows(b *testing.B) {
	const rows = 50_000
	tbl, _, _, prefixes, cleanup := buildWideAllTypesCompositeTable(b, rows)
	defer cleanup()

	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	proj := []int{0, 3, 5, 6}
	lo := prefixes[2500]
	hi := prefixUpperBound(lo)
	run := func() {
		got := 0
		err := tbl.ScanColumnarRangeInto(lo, hi, false, proj, dst, nil, func(batch *columnbatch.Batch, startRow, endRow int) error {
			got += endRow - startRow
			return nil
		})
		if err != nil || got != 10 {
			b.Fatalf("got=%d err=%v", got, err)
		}
	}
	run()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		run()
	}
}
