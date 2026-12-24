package driver

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/paxblock"
	"github.com/thesyncim/vibedb/store"
)

func querySingleInt64(t *testing.T, s *Session, sqlText string) int64 {
	t.Helper()
	cur, err := s.Query(t.Context(), sqlText)
	if err != nil {
		t.Fatalf("query %q: %v", sqlText, err)
	}
	defer func() { _ = cur.Close() }()
	if !cur.Next() {
		t.Fatalf("query %q returned 0 rows, want 1", sqlText)
	}
	cell := cur.Cell(0)
	v, ok := cell.Int64()
	if !ok {
		t.Fatalf("query %q returned non-int64 cell %+v", sqlText, cell)
	}
	if cur.Next() {
		t.Fatalf("query %q returned >1 rows, want 1", sqlText)
	}
	return v
}

func memoryColumnsByteSize(tbl *tempTable) int64 {
	if tbl == nil || tbl.rows.columns == nil {
		return 0
	}
	var total int64
	for _, f := range tbl.rows.columns.fields {
		for _, p := range f.pages {
			total += int64(len(p.data))
		}
		if f.text != nil {
			total += int64(len(f.text.raw))
		}
	}
	return total
}

func TestMemoryPAXExecSQLParityAndInvalidation(t *testing.T) {
	s := NewMemorySession()
	t.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewPCG(77, 99))
	const rows = 2500 // 2 sealed blocks (2048) + 452 hot rows
	tbl := populateMemoryBenchTable(t, s, "orders", rows, rng)
	idCol := ColumnIndex(tbl, "id")
	valCol := ColumnIndex(tbl, "val")
	tagCol := ColumnIndex(tbl, "tag")

	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	t.Cleanup(func() { _ = exec.Close() })

	var gen uint64 = 1
	// 1. Initial parity against SQL: COUNT(*), COUNT(val), SUM(val), point PK, range.
	wantCount := querySingleInt64(t, s, "SELECT COUNT(*) FROM orders")
	wantSum := querySingleInt64(t, s, "SELECT SUM(val) FROM orders")
	gotCount, err := exec.PAXCount(tbl, gen)
	if err != nil || int64(gotCount) != wantCount {
		t.Fatalf("PAXCount = (%d, %v), want (%d, nil)", gotCount, err, wantCount)
	}
	gotNonNull, err := exec.PAXCountNonNull(tbl, gen, valCol)
	if err != nil || int64(gotNonNull) != wantCount {
		t.Fatalf("PAXCountNonNull = (%d, %v), want (%d, nil)", gotNonNull, err, wantCount)
	}
	gotSum, gotSumCnt, err := exec.PAXSumColI64(tbl, gen, valCol)
	if err != nil || gotSum != wantSum || int64(gotSumCnt) != wantCount {
		t.Fatalf("PAXSumColI64 = (%d, %d, %v), want (%d, %d, nil)", gotSum, gotSumCnt, err, wantSum, wantCount)
	}

	snap := exec.PAXSnapshot()
	if snap.SealedBlockCount() != 2 || snap.HotRowCount() != rows-2048 {
		t.Fatalf("unexpected PAX split: sealed=%d hot=%d", snap.SealedBlockCount(), snap.HotRowCount())
	}
	// Cached hit returns identical snapshot pointer.
	snap2, err := exec.EnsurePAXSnapshot(tbl, gen)
	if err != nil || snap2 != snap {
		t.Fatalf("expected cached snapshot pointer hit, err=%v", err)
	}

	// Point PK parity in both sealed block 0 and hot tail.
	var byteBuf [64]byte
	for _, pk := range []int64{1, 17, 1024, 2048, 2049, 2500} {
		wantVal := querySingleInt64(t, s, fmt.Sprintf("SELECT val FROM orders WHERE id = %d", pk))
		rid, found, err := exec.PAXLookupPK(tbl, gen, pk)
		if err != nil || !found {
			t.Fatalf("PAXLookupPK(%d) = (%d, %v, %v)", pk, rid, found, err)
		}
		v, ok, err := exec.PAXReadInt64(tbl, gen, valCol, rid)
		if err != nil || !ok || v != wantVal {
			t.Fatalf("PAXReadInt64(pk=%d) = (%d, %v, %v), want %d", pk, v, ok, err, wantVal)
		}
		tb, ok, err := exec.PAXReadBytesInto(tbl, gen, tagCol, rid, byteBuf[:0])
		if err != nil || !ok || len(tb) == 0 {
			t.Fatalf("PAXReadBytesInto(pk=%d) = (%q, %v, %v)", pk, tb, ok, err)
		}
	}
	if _, found, err := exec.PAXLookupPK(tbl, gen, 999_999); err != nil || found {
		t.Fatalf("missing PK unexpectedly found: (%v, %v)", found, err)
	}

	// Range scan parity + zone-map skip.
	wantRangeCnt := querySingleInt64(t, s, "SELECT COUNT(*) FROM orders WHERE val >= 100 AND val <= 500")
	var rangeDst []uint32
	rangeDst, skipped, err := exec.PAXScanRangeInto(tbl, gen, valCol, 100, 500, rangeDst[:0])
	if err != nil || skipped != 0 || int64(len(rangeDst)) != wantRangeCnt {
		t.Fatalf("PAXScanRangeInto = (len=%d, skipped=%d, err=%v), want %d", len(rangeDst), skipped, err, wantRangeCnt)
	}
	rangeDst, skipped, err = exec.PAXScanRangeInto(tbl, gen, idCol, 900_000, 999_999, rangeDst[:0])
	if err != nil || len(rangeDst) != 0 || skipped != 3 {
		t.Fatalf("expected all 3 blocks skipped, got len=%d skipped=%d err=%v", len(rangeDst), skipped, err)
	}

	// 2. Post-INSERT invalidation (row count changes automatically even with same gen).
	columnExec(t, s, "INSERT INTO orders(id,grp,val,ts,tag) VALUES (2501, 7, 12345, 99999, 'omega')")
	tbl, _, _ = s.conn.temps.lookup("orders")
	wantSum = querySingleInt64(t, s, "SELECT SUM(val) FROM orders")
	if s2, c2, err := exec.PAXSumColI64(tbl, gen, valCol); err != nil || c2 != rows+1 || s2 != wantSum {
		t.Fatalf("post-INSERT PAXSumColI64 = (%d, %d, %v), want (%d, %d, nil)", s2, c2, err, wantSum, rows+1)
	}
	if rid, found, err := exec.PAXLookupPK(tbl, gen, 2501); err != nil || !found {
		t.Fatalf("post-INSERT PK 2501 missing: (%d, %v, %v)", rid, found, err)
	} else if tb, ok, _ := exec.PAXReadBytesInto(tbl, gen, tagCol, rid, byteBuf[:0]); !ok || !bytes.Equal(tb, []byte(`"omega"`)) {
		t.Fatalf("post-INSERT tag = (%q, %v), want %q", tb, ok, `"omega"`)
	}

	// 3. Post-UPDATE invalidation (caller bumps gen for in-place column update).
	columnExec(t, s, "UPDATE orders SET val = 77777 WHERE id = 5")
	gen++
	tbl, _, _ = s.conn.temps.lookup("orders")
	wantSum = querySingleInt64(t, s, "SELECT SUM(val) FROM orders")
	if rid, found, err := exec.PAXLookupPK(tbl, gen, 5); err != nil || !found {
		t.Fatalf("post-UPDATE PK 5 missing")
	} else if v, ok, _ := exec.PAXReadInt64(tbl, gen, valCol, rid); !ok || v != 77777 {
		t.Fatalf("post-UPDATE val(5) = (%d, %v), want 77777", v, ok)
	}
	if s2, _, err := exec.PAXSumColI64(tbl, gen, valCol); err != nil || s2 != wantSum {
		t.Fatalf("post-UPDATE PAXSumColI64 = (%d, %v), want %d", s2, err, wantSum)
	}

	// 4. Post-DELETE invalidation: DELETE materializes memoryColumns back to
	// JSON-backed rows (tbl.rows.columns == nil), so PAX must fail closed and
	// clear the stale cached snapshot while SQL serves the exact updated state.
	columnExec(t, s, "DELETE FROM orders WHERE id = 10")
	gen++
	tbl, _, _ = s.conn.temps.lookup("orders")
	wantCount = querySingleInt64(t, s, "SELECT COUNT(*) FROM orders")
	wantSum = querySingleInt64(t, s, "SELECT SUM(val) FROM orders")
	if wantCount != rows {
		t.Fatalf("post-DELETE SQL count = %d, want %d", wantCount, rows)
	}
	if _, err := exec.PAXCount(tbl, gen); !errors.Is(err, ErrMemoryFastUnsupported) {
		t.Fatalf("post-DELETE PAXCount expected ErrMemoryFastUnsupported, got %v", err)
	}
	if exec.PAXSnapshot() != nil {
		t.Fatalf("expected stale cached PAXSnapshot to be cleared on fail-closed transition")
	}
	_ = wantSum

	// 5. Fail-closed on unsupported table (nullable SQL row-backed table & text PK).
	columnExec(t, s, "CREATE TABLE nullable_t(id BIGINT PRIMARY KEY, v BIGINT)")
	columnExec(t, s, "INSERT INTO nullable_t(id,v) VALUES (1, 10), (2, NULL)")
	nt, _, _ := s.conn.temps.lookup("nullable_t")
	if _, err := exec.EnsurePAXSnapshot(nt, 1); !errors.Is(err, ErrMemoryFastUnsupported) {
		t.Fatalf("expected ErrMemoryFastUnsupported for nullable JSON-backed table, got %v", err)
	}
	columnExec(t, s, "CREATE TABLE textpk_t(id TEXT PRIMARY KEY, v BIGINT NOT NULL)")
	columnExec(t, s, "INSERT INTO textpk_t(id,v) VALUES ('a', 1), ('b', 2)")
	tt, _, _ := s.conn.temps.lookup("textpk_t")
	if _, err := exec.EnsurePAXSnapshot(tt, 1); !errors.Is(err, ErrMemoryFastUnsupported) {
		t.Fatalf("expected ErrMemoryFastUnsupported for text PK table, got %v", err)
	}
}

func TestMemoryPAXExecInMemSnapshotWithNulls(t *testing.T) {
	inMemTbl, err := store.NewInMemColumnarTable(store.InMemSchema{
		PKCol: 0,
		Cols: []store.InMemColSpec{
			{Name: "id", Kind: store.InMemColInt64},
			{Name: "val", Kind: store.InMemColInt64},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	b := inMemTbl.NewBuilder()
	var wantSum int64
	var wantNonNull uint64
	for i := range 1500 {
		b.SetInt64(0, int64(i+1))
		if i%5 != 0 {
			v := int64(10 + i*3)
			b.SetInt64(1, v)
			wantSum += v
			wantNonNull++
		}
		b.CommitRow()
	}
	inMemSnap, err := b.Publish()
	if err != nil {
		t.Fatal(err)
	}

	exec := NewMemoryFastExecutor(0)
	t.Cleanup(func() { _ = exec.Close() })

	paxSnap, err := exec.EnsurePAXSnapshotFromInMem(inMemSnap, 1, paxblock.DefaultMaxRows)
	if err != nil {
		t.Fatal(err)
	}
	var qs paxblock.QueryScratch
	gotSum, gotCnt, err := paxSnap.SumColI64(1, &qs)
	if err != nil || gotSum != wantSum || gotCnt != wantNonNull {
		t.Fatalf("nullable SumColI64 = (%d, %d, %v), want (%d, %d, nil)", gotSum, gotCnt, err, wantSum, wantNonNull)
	}
	gotNN, err := paxSnap.CountNonNull(1, &qs)
	if err != nil || gotNN != wantNonNull {
		t.Fatalf("nullable CountNonNull = (%d, %v), want %d", gotNN, err, wantNonNull)
	}
	// Cached hit returns identical snapshot pointer.
	paxSnap2, err := exec.EnsurePAXSnapshotFromInMem(inMemSnap, 1, paxblock.DefaultMaxRows)
	if err != nil || paxSnap2 != paxSnap {
		t.Fatalf("expected cached InMem PAX snapshot hit")
	}
	// Generation bump invalidates cache cleanly.
	paxSnap3, err := exec.EnsurePAXSnapshotFromInMem(inMemSnap, 2, paxblock.DefaultMaxRows)
	if err != nil || paxSnap3 == paxSnap {
		t.Fatalf("expected gen bump to rebuild PAX snapshot")
	}
}

func TestMemoryPAXExecWarmZeroAllocs(t *testing.T) {
	s := NewMemorySession()
	t.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewPCG(11, 22))
	const rows = 10*1024 + 256
	tbl := populateMemoryBenchTable(t, s, "pax_warm", rows, rng)
	idCol := ColumnIndex(tbl, "id")
	valCol := ColumnIndex(tbl, "val")
	tagCol := ColumnIndex(tbl, "tag")

	exec := NewMemoryFastExecutor(0)
	t.Cleanup(func() { _ = exec.Close() })
	const gen uint64 = 1
	if _, err := exec.EnsurePAXSnapshot(tbl, gen); err != nil {
		t.Fatal(err)
	}
	hotPK := int64(10*1024 + 100)
	missPK := int64(999_999)
	rangeDst := make([]uint32, 0, rows)
	byteDst := make([]byte, 0, 64)

	cases := []struct {
		name string
		fn   func()
	}{
		{"EnsurePAXSnapshot_hit", func() {
			if _, err := exec.EnsurePAXSnapshot(tbl, gen); err != nil {
				panic(err)
			}
		}},
		{"PAXLookupPK_hot_hit", func() {
			if _, ok, err := exec.PAXLookupPK(tbl, gen, hotPK); err != nil || !ok {
				panic("miss")
			}
		}},
		{"PAXLookupPK_BFF1_miss", func() {
			if _, ok, err := exec.PAXLookupPK(tbl, gen, missPK); err != nil || ok {
				panic("hit")
			}
		}},
		{"PAXScanRange_zonemap_skip", func() {
			var skipped int
			var err error
			rangeDst, skipped, err = exec.PAXScanRangeInto(tbl, gen, idCol, 900_000, 999_999, rangeDst[:0])
			if err != nil || skipped != 11 {
				panic("not skipped")
			}
		}},
		{"PAXSumColI64", func() {
			if _, cnt, err := exec.PAXSumColI64(tbl, gen, valCol); err != nil || cnt != rows {
				panic("bad sum")
			}
		}},
		{"PAXCount", func() {
			if c, err := exec.PAXCount(tbl, gen); err != nil || c != rows {
				panic("bad count")
			}
		}},
		{"PAXCountNonNull", func() {
			if c, err := exec.PAXCountNonNull(tbl, gen, valCol); err != nil || c != rows {
				panic("bad nonnull")
			}
		}},
		{"PAXReadBytesInto", func() {
			var ok bool
			var err error
			byteDst, ok, err = exec.PAXReadBytesInto(tbl, gen, tagCol, 10, byteDst[:0])
			if err != nil || !ok || len(byteDst) == 0 {
				panic("bad bytes")
			}
		}},
	}
	for _, tc := range cases {
		for range 5 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(50, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkMemoryPAXExec(b *testing.B) {
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewPCG(2026, 15))
	const rows = 50_000
	tbl := populateMemoryBenchTable(b, s, "pax_bench", rows, rng)
	idCol := ColumnIndex(tbl, "id")
	valCol := ColumnIndex(tbl, "val")

	exec := NewMemoryFastExecutor(0)
	b.Cleanup(func() { _ = exec.Close() })
	const gen uint64 = 1
	if _, err := exec.EnsurePAXSnapshot(tbl, gen); err != nil {
		b.Fatal(err)
	}
	st := exec.PAXStats()
	memColsBytes := memoryColumnsByteSize(tbl)
	b.Logf("rows=%d memColumns=%dB sealed=%d hot=%d paxSealedRaw=%dB paxSealed=%dB (%.2fx) paxFull=%dB (%.2fx) [uct=%d bff=%d post=%d]",
		st.Rows, memColsBytes, st.SealedBlocks, st.HotRows, st.SealedRawBytes, st.SealedBytes, st.SealedRatio,
		st.SealedBytes+st.HotRawBytes, st.CompressionRatio, st.UCTBytes, st.PKFilterBytes, st.PostingsBytes)

	hotPK := int64(st.SealedRows + 100)
	rangeDst := make([]uint32, 0, rows)

	b.Run("PAX_Hot_LookupPK", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, ok, _ := exec.PAXLookupPK(tbl, gen, hotPK); !ok {
				b.Fatal("miss")
			}
		}
	})
	b.Run("PAX_BFF1_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, ok, _ := exec.PAXLookupPK(tbl, gen, 999_999); ok {
				b.Fatal("hit")
			}
		}
	})
	b.Run("PAX_ZoneMap_SkipAll", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var skipped int
			rangeDst, skipped, _ = exec.PAXScanRangeInto(tbl, gen, idCol, 900_000, 999_999, rangeDst[:0])
			if skipped != st.SealedBlocks+1 {
				b.Fatalf("skipped=%d", skipped)
			}
		}
	})
	b.Run("PAX_SumColI64", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, cnt, _ := exec.PAXSumColI64(tbl, gen, valCol); cnt != rows {
				b.Fatal("bad cnt")
			}
		}
	})
	b.Run("SQL_PointPK_Baseline", func(b *testing.B) {
		stmt := runtimePrepare(b, s, "SELECT val FROM pax_bench WHERE id = ?")
		ctx := b.Context()
		args := []any{hotPK}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			r, err := stmt.Query(ctx, args)
			if err != nil {
				b.Fatal(err)
			}
			_ = r.Close()
		}
	})
	b.Run("SQL_SumCol_Baseline", func(b *testing.B) {
		stmt := runtimePrepare(b, s, "SELECT SUM(val) FROM pax_bench")
		ctx := b.Context()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			r, err := stmt.Query(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			_ = r.Close()
		}
	})
}
