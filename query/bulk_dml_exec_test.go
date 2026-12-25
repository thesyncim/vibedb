package query

import (
	"bytes"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildTestBulkFixture(tb testing.TB, leaves, rowsPerLeaf, cols, indexCount int) (*BulkDMLExecutor, *storeio.DeleteTable, *storeio.ColumnSwapTable, *storeio.LazySecondaryIndexes) {
	tb.Helper()
	zones := make([]storeio.LeafZoneMap, leaves)
	for i := range leaves {
		minK := int64(i * rowsPerLeaf)
		zones[i] = storeio.LeafZoneMap{
			ID:       uint64(i + 1),
			RowCount: uint32(rowsPerLeaf),
			MinKey:   minK,
			MaxKey:   minK + int64(rowsPerLeaf) - 1,
		}
	}
	dt := storeio.NewDeleteTable(zones)

	totalRows := leaves * rowsPerLeaf
	schema := make([]storeio.ColumnKind, cols)
	chunks := make([]*storeio.ColumnChunk, cols)
	vals := make([]int64, totalRows)
	for r := range totalRows {
		vals[r] = int64(r)
	}
	for c := range cols {
		schema[c] = storeio.ColumnInt64
		ch, err := storeio.BuildInt64Chunk(1, vals)
		if err != nil {
			tb.Fatal(err)
		}
		chunks[c] = ch
	}
	ct, err := storeio.NewColumnSwapTable(schema, uint32(totalRows), chunks)
	if err != nil {
		tb.Fatal(err)
	}

	reg := storeio.NewLazyDeleteRegistry(3000)
	li := storeio.NewLazySecondaryIndexes(reg, indexCount)
	postingIDs := make([]uint32, 0, totalRows/8)
	for r := 0; r < totalRows; r += 8 {
		postingIDs = append(postingIDs, uint32(r))
	}
	for idx := range indexCount {
		if err := li.SetPosting(idx, 1, storeio.NewPostingBlock(postingIDs)); err != nil {
			tb.Fatal(err)
		}
	}

	exec, err := NewBulkDMLExecutor(dt, ct, li, BulkDMLOptions{
		CompactThresholdPct: 50,
		IndexCount:          indexCount,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return exec, dt, ct, li
}

func TestBulkDMLExecutorMVCCRollbackAndExplain(t *testing.T) {
	exec, _, _, _ := buildTestBulkFixture(t, 4, 16, 4, 3)
	var sc BulkDMLScratch

	// Pre-DML snapshot at tx 1.
	snap1 := exec.AcquireSnapshot(1)
	defer snap1.Release()

	// Tier 0 zone-map drop covers leaf 0 (0..15) and leaf 1 (16..31); partial on leaf 2 (32..47).
	resDrop, err := exec.DeleteRange(0, 35, 2, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if resDrop.Tier != BulkTierZoneMapDrop || resDrop.LeavesDropped != 2 || resDrop.LeavesPartial != 1 || resDrop.LeavesSkipped != 1 {
		t.Fatalf("unexpected drop result: %+v", resDrop)
	}
	if resDrop.RowsAffected != 32 || resDrop.IndexWritesAvoided != 96 {
		t.Fatalf("unexpected drop accounting: %+v", resDrop)
	}
	exp := resDrop.Explain()
	if !strings.Contains(exp, "tier=zone_map_drop") || !strings.Contains(exp, "idx_writes_avoided=96") {
		t.Fatalf("unexpected explain: %q", exp)
	}

	// Snapshot isolation: snap1 (tx 1) still sees leaf 0 live; snap2 (tx 2) sees leaf 0 deleted.
	if snap1.IsRowDeleted(0, 5) {
		t.Fatal("snap1 must not see tx 2 delete")
	}
	snap2 := exec.AcquireSnapshot(2)
	defer snap2.Release()
	if !snap2.IsRowDeleted(0, 5) || snap2.IsRowDeleted(2, 0) {
		t.Fatal("snap2 visibility mismatch")
	}

	// O(1) rollback reverts tx 2 drops cleanly.
	if reverted := exec.RollbackTx(2); reverted != 2 {
		t.Fatalf("reverted=%d, want 2", reverted)
	}
	if snap2.IsRowDeleted(0, 5) {
		t.Fatal("expected row 5 visible after rollback of tx 2")
	}

	// Tier 1 positional delete crossing 50% threshold flags inline compaction + lazy M3 tombstone.
	delPos := []uint32{0, 1, 2, 3, 4, 5, 6, 7, 8} // 9/16 = 56.25% >= 50%
	globalIDs := []uint32{0, 8}
	resSel, err := exec.DeleteSelective(0, delPos, globalIDs, 3, true, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if resSel.Tier != BulkTierPositionalDelete || resSel.SecondaryTier != BulkTierInlineCompact || resSel.LeavesCompacted != 1 {
		t.Fatalf("unexpected selective result: %+v", resSel)
	}
	if !strings.Contains(resSel.Explain(), "secondary=inline_compact") {
		t.Fatalf("unexpected selective explain: %q", resSel.Explain())
	}
	// Earlier snapshot snap1 still sees global ID 0 and 8 live in secondary index!
	var liveBuf []uint32
	live1, _, _, err := snap1.LookupIndexLiveInto(0, 1, liveBuf, &sc.BM)
	if err != nil || len(live1) != 8 {
		t.Fatalf("snap1 index lookup: len=%d err=%v, want 8", len(live1), err)
	}
	snap3 := exec.AcquireSnapshot(3)
	defer snap3.Release()
	live3, dead3, _, err := snap3.LookupIndexLiveInto(0, 1, liveBuf, &sc.BM)
	if err != nil || len(live3) != 6 || dead3 != 2 {
		t.Fatalf("snap3 index lookup: live=%d dead=%d err=%v, want 6/2", len(live3), dead3, err)
	}

	// Tier 2 synchronous inline gather-copy compaction.
	vals := make([]int64, 16)
	for i := range vals {
		vals[i] = int64(i)
	}
	var compactDst []int64
	surv, cst := exec.CompactInt64LeafInto(0, vals, 3, compactDst, &sc)
	if cst.SurvivingRows != 7 || cst.DeadRows != 9 || len(surv) != 7 || surv[0] != 9 {
		t.Fatalf("unexpected compact result: surv=%v cst=%+v", surv, cst)
	}

	// M2 staged COW column swap: rollback leaves manifest untouched; commit shares untouched chunk pointers.
	sc.Mask.SetSorted([]uint32{0, 2, 4}, sc.BM.RunBuf)
	muts := []storeio.ColumnMutation{{Col: 1, Op: storeio.MutAddInt64, DeltaInt: 100}}
	staged, err := exec.StageUpdateColumns(&sc.Mask, muts, 4)
	if err != nil {
		t.Fatal(err)
	}
	staged.Rollback()
	if snap3.Cols.Chunk(1).Int64At(0) != 0 {
		t.Fatal("rollback leaked column mutation")
	}

	resSwap, err := exec.UpdateColumns(&sc.Mask, muts, 5, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if resSwap.ColumnsSwapped != 1 || resSwap.ColumnsUnchanged != 3 {
		t.Fatalf("unexpected swap result: %+v", resSwap)
	}
	snap5 := exec.AcquireSnapshot(5)
	defer snap5.Release()
	if snap5.Cols.Chunk(0) != snap3.Cols.Chunk(0) || snap5.Cols.Chunk(2) != snap3.Cols.Chunk(2) {
		t.Fatal("untouched column pointers were not shared")
	}
	if snap5.Cols.Chunk(1).Int64At(0) != 100 || snap3.Cols.Chunk(1).Int64At(0) != 0 {
		t.Fatal("COW column MVCC isolation violated")
	}
}

func TestBulkDMLExecutorWarmZeroAllocs(t *testing.T) {
	exec, _, _, _ := buildTestBulkFixture(t, 4, 256, 8, 4)
	var sc BulkDMLScratch
	sc.Mask.SetSorted([]uint32{1, 5, 9, 13}, sc.BM.RunBuf)
	muts := []storeio.ColumnMutation{{Col: 2, Op: storeio.MutAddInt64, DeltaInt: 7}}
	sc.ExplainBuf = make([]byte, 0, 192)

	// Warm M2 + Explain path.
	if allocs := alloctest.PerRun(100, func() {
		res, err := exec.UpdateColumns(&sc.Mask, muts, 10, &sc)
		if err != nil {
			t.Fatal(err)
		}
		sc.ExplainBuf = res.AppendExplain(sc.ExplainBuf[:0])
		if len(sc.ExplainBuf) == 0 {
			t.Fatal("empty explain")
		}
	}); allocs != 0 {
		t.Fatalf("UpdateColumns+Explain warm allocs=%v, want 0", allocs)
	}

	// Warm Tier 0 DeleteRange + O(1) RollbackTx cycle.
	if allocs := alloctest.PerRun(100, func() {
		res, err := exec.DeleteRange(0, 511, 20, &sc)
		if err != nil || res.LeavesDropped != 2 {
			t.Fatalf("res=%+v err=%v", res, err)
		}
		if exec.RollbackTx(20) != 2 {
			t.Fatal("bad rollback")
		}
	}); allocs != 0 {
		t.Fatalf("DeleteRange+Rollback warm allocs=%v, want 0", allocs)
	}

	// Warm AcquireSnapshot + Index lookup.
	var liveDst = make([]uint32, 0, 128)
	if allocs := alloctest.PerRun(100, func() {
		snap := exec.AcquireSnapshot(1)
		var err error
		liveDst, _, _, err = snap.LookupIndexLiveInto(0, 1, liveDst[:0], &sc.BM)
		snap.Release()
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("AcquireSnapshot+LookupIndexLiveInto warm allocs=%v, want 0", allocs)
	}

	// Invalid config check.
	if _, err := NewBulkDMLExecutor(nil, nil, nil, BulkDMLOptions{}); err == nil {
		t.Fatal("expected invalid config error")
	}
	if _, err := NewBulkDMLExecutor(nil, nil, nil, BulkDMLOptions{CompactThresholdPct: 101}); err == nil {
		t.Fatal("expected invalid threshold error")
	}
	_ = bytes.Equal(nil, nil)
}

func BenchmarkBulkDML1M16Cols6Idx(b *testing.B) {
	// 1,048,576 rows across 256 leaves (4,096 rows/leaf), 16 columns, 6 secondary indexes.
	const (
		leaves      = 256
		rowsPerLeaf = 4096
		cols        = 16
		idxCount    = 6
	)
	exec, _, _, _ := buildTestBulkFixture(b, leaves, rowsPerLeaf, cols, idxCount)
	var sc BulkDMLScratch
	ids := make([]uint32, 0, 10000)
	for r := 0; r < leaves*rowsPerLeaf; r += 105 {
		ids = append(ids, uint32(r))
	}
	sc.Mask.SetSorted(ids, sc.BM.RunBuf)
	muts := []storeio.ColumnMutation{{Col: 3, Op: storeio.MutAddInt64, DeltaInt: 1}}

	b.Run("DeleteRange500k_ZoneMapDrop+Rollback", func(b *testing.B) {
		b.ReportAllocs()
		tx := uint64(10)
		for b.Loop() {
			tx++
			if _, err := exec.DeleteRange(0, 524287, tx, &sc); err != nil {
				b.Fatal(err)
			}
			exec.RollbackTx(tx)
		}
	})

	b.Run("Update1of16Cols_10kRows_COWSwap", func(b *testing.B) {
		b.ReportAllocs()
		tx := uint64(1000)
		for b.Loop() {
			tx++
			if _, err := exec.UpdateColumns(&sc.Mask, muts, tx, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("LookupIndexLive_6IdxRegistry", func(b *testing.B) {
		b.ReportAllocs()
		dst := make([]uint32, 0, (leaves*rowsPerLeaf)/8+1)
		snap := exec.AcquireSnapshot(1)
		defer snap.Release()
		for b.Loop() {
			if _, _, _, err := snap.LookupIndexLiveInto(0, 1, dst[:0], &sc.BM); err != nil {
				b.Fatal(err)
			}
		}
	})
}
