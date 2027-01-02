package durable

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// TestColumnarMacroSplitRespectsFreeZones reproduces the page-cache zone
// overflow where structuralSplitColumnarMacroTablet relocated len(current)/2
// ~48 KiB leaves in one transaction without bounding spillCount by FreeZones.
// With an 8 MiB cache (128 zones of 64 KiB) and a saturated tablet of ~432+
// leaves, an unbounded half-tablet spill (~216 leaves) overflows the cache with
// ErrPageCachePinned.
func TestColumnarMacroSplitRespectsFreeZones(t *testing.T) {
	run := func(t *testing.T, name string, durability DurabilityMode, residentBytes int64, bufferCount int) {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, name+".vdb")
		f := openTestColumnarFile(t, path)
		opts := Options{
			Durability:        durability,
			ResidentBytes:     residentBytes,
			MaxDocumentBytes:  16 << 10,
			MaxBatchDocuments: 8,
			BufferCount:       bufferCount,
			MaxKeyBytes:       256,
		}
		col, err := Create(f, opts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}

		const (
			totalGroups  = 200
			rowsPerGroup = 3
			totalRows    = totalGroups * rowsPerGroup // 600 leaves (~48 KiB each)
			payloadBytes = 36 << 10
			batchGroups  = 16
		)
		var wantSum int64
		allKeys := make([][]byte, 0, totalRows)
		for startGroup := 0; startGroup < totalGroups; startGroup += batchGroups {
			count := min(batchGroups, totalGroups-startGroup)
			keys, b := buildMacroColumnarBatch(startGroup, count, rowsPerGroup, payloadBytes)
			err := col.PutColumnarBatch(keys, b)
			columnbatch.PutBatch(b)
			if err != nil {
				_ = col.Close()
				f.Close()
				t.Fatalf("PutColumnarBatch groups [%d,%d): %v", startGroup, startGroup+count, err)
			}
			for i := range keys {
				id := int64(startGroup*rowsPerGroup + i)
				wantSum += id%1000 + 1
			}
			allKeys = append(allKeys, keys...)
		}

		// Verify inserts targeting the saturated left tablet also succeed
		// cleanly after a capped macro-split.
		leftProbeBatch := columnbatch.GetBatch()
		leftProbeBatch.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "payload", Type: columnbatch.TypeBytes},
		)
		leftProbeKey := makeMacroColumnarKey(0, 9)
		leftProbeBuf := make([]byte, payloadBytes)
		x := uint64(999999)*2654435761 + 17
		for i := range leftProbeBuf {
			x = x*6364136223846793005 + 1442695040888963407
			leftProbeBuf[i] = byte(x >> 56)
		}
		leftProbeBatch.Cols[0].AppendInt64(totalRows)
		leftProbeBatch.Cols[1].AppendInt64(777)
		leftProbeBatch.Cols[2].AppendBytes(leftProbeBuf)
		leftProbeBatch.Rows = 1
		err = col.PutColumnarBatch([][]byte{leftProbeKey}, leftProbeBatch)
		columnbatch.PutBatch(leftProbeBatch)
		if err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("PutColumnarBatch left-tablet follow-up: %v", err)
		}
		wantSum += 777
		const wantRows = totalRows + 1

		stats := col.Stats()
		if stats.PrimaryMacroSplits == 0 {
			_ = col.Close()
			f.Close()
			t.Fatalf("expected PrimaryMacroSplits > 0, got 0 (required=%d)", stats.PrimaryMacroSplitRequired)
		}
		if stats.PrimaryMacroSplitRequired != 0 {
			_ = col.Close()
			f.Close()
			t.Fatalf("expected PrimaryMacroSplitRequired == 0, got %d", stats.PrimaryMacroSplitRequired)
		}

		router := col.primaryRouter.Load()
		if router == nil {
			_ = col.Close()
			f.Close()
			t.Fatal("nil primaryRouter after macro-split")
		}
		tablets := make(map[uint32]int)
		for rank := range router.Len() {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				_ = col.Close()
				f.Close()
				t.Fatalf("RouteAtRank(%d) failed", rank)
			}
			tid, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
			if !ok {
				_ = col.Close()
				f.Close()
				t.Fatalf("invalid bucket %d", route.Bucket)
			}
			tablets[tid]++
		}
		if len(tablets) < 2 {
			_ = col.Close()
			f.Close()
			t.Fatalf("expected >= 2 tablets after macro-split, got %d (%v)", len(tablets), tablets)
		}
		t.Logf("%s: ResidentBytes=%d MiB, maxTxPages=%d, tablets=%d (%v), macroSplits=%d",
			name, residentBytes>>20, col.options.maxTransactionPages, len(tablets), tablets, stats.PrimaryMacroSplits)

		if col.Len() != wantRows {
			_ = col.Close()
			f.Close()
			t.Fatalf("Len()=%d want %d", col.Len(), wantRows)
		}

		// Verify every key via full scan and spot-check lookups across tablets.
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		var gotRows int
		var gotSum int64
		if err := col.ScanColumnarInto([]int{0, 1}, dst, func(b *columnbatch.Batch) error {
			s, _, _ := columnbatch.SumInt64(&b.Cols[1], nil)
			gotSum += s
			gotRows += b.Rows
			return nil
		}); err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("ScanColumnarInto: %v", err)
		}
		if gotRows != wantRows || gotSum != wantSum {
			_ = col.Close()
			f.Close()
			t.Fatalf("scan got rows=%d sum=%d, want %d / %d", gotRows, gotSum, wantRows, wantSum)
		}

		rowDst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(rowDst)
		for _, idx := range []int{0, 1, totalRows / 3, totalRows / 2, (2 * totalRows) / 3, totalRows - 1} {
			found, err := col.GetColumnarInto(allKeys[idx], []int{0, 1}, rowDst)
			if err != nil || !found {
				_ = col.Close()
				f.Close()
				t.Fatalf("GetColumnarInto(%d): found=%v err=%v", idx, found, err)
			}
			if rowDst.Rows != 1 || rowDst.Cols[0].Int64(0) != int64(idx) || rowDst.Cols[1].Int64(0) != int64(idx%1000+1) {
				_ = col.Close()
				f.Close()
				t.Fatalf("GetColumnarInto(%d) mismatch: id=%d amt=%d", idx, rowDst.Cols[0].Int64(0), rowDst.Cols[1].Int64(0))
			}
		}
		if found, err := col.GetColumnarInto(leftProbeKey, []int{0, 1}, rowDst); err != nil || !found || rowDst.Cols[0].Int64(0) != totalRows || rowDst.Cols[1].Int64(0) != 777 {
			_ = col.Close()
			f.Close()
			t.Fatalf("GetColumnarInto(leftProbeKey): found=%v err=%v", found, err)
		}

		if err := col.Flush(); err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("Flush: %v", err)
		}
		if err := col.Close(); err != nil {
			f.Close()
			t.Fatalf("Close: %v", err)
		}
		f.Close()

		fV := openTestColumnarFile(t, path)
		report, err := Verify(fV)
		fV.Close()
		if err != nil || !report.OK() {
			t.Fatalf("Verify: err=%v findings=%+v", err, report.Findings)
		}
		if report.Documents != wantRows {
			t.Fatalf("Verify documents=%d want %d", report.Documents, wantRows)
		}

		f2 := openTestColumnarFile(t, path)
		col2, err := Open(f2, opts)
		if err != nil {
			f2.Close()
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			_ = col2.Close()
			_ = f2.Close()
		}()
		if col2.Len() != wantRows {
			t.Fatalf("reopened Len()=%d want %d", col2.Len(), wantRows)
		}
	}

	t.Run("AsyncVisible16MiB", func(t *testing.T) {
		// BufferCount=512 allows ~450 tx pages while the page cache holds far
		// fewer 64 KiB zones, so an unbounded half-tablet spill overflows
		// FreeZones without macroSplitZoneBudget.
		run(t, "async_16mib", DurabilityAsyncVisible, 16<<20, 512)
	})
	t.Run("AsyncVisible8MiB", func(t *testing.T) {
		run(t, "async_8mib", DurabilityAsyncVisible, 8<<20, 256)
	})
	t.Run("Sync8MiB", func(t *testing.T) {
		run(t, "sync_8mib", DurabilitySync, 8<<20, 256)
	})
}

func TestColumnarMacroSplitZoneBudgetBounds(t *testing.T) {
	t.Run("BoundedWithHeadroom", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "budget_16m.vdb")
		f := openTestColumnarFile(t, path)
		opts := Options{
			Durability:        DurabilityAsyncVisible,
			ResidentBytes:     16 << 20,
			MaxDocumentBytes:  16 << 10,
			MaxBatchDocuments: 8,
			BufferCount:       512,
			MaxKeyBytes:       256,
		}
		col, err := Create(f, opts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		defer func() {
			_ = col.Close()
			_ = f.Close()
		}()

		freeBefore := col.cache.DirtyPlacement().FreeZones
		budget, limited, err := col.macroSplitZoneBudget(1024)
		if err != nil {
			t.Fatalf("macroSplitZoneBudget: %v", err)
		}
		if !limited {
			t.Fatal("expected limited=true with live cache")
		}
		if budget < 1 || budget >= freeBefore {
			t.Fatalf("budget=%d out of valid range [1, %d)", budget, freeBefore)
		}
		t.Logf("%s", fmt.Sprintf("16MiB: freeZones=%d budget=%d maxTxPages=%d", freeBefore, budget, col.options.maxTransactionPages))
		if freeBefore >= 80 && freeBefore-budget-storeio.SegmentedTabletRouterMaxPages < 32 {
			t.Fatalf("insufficient headroom=%d (freeBefore=%d budget=%d)",
				freeBefore-budget-storeio.SegmentedTabletRouterMaxPages, freeBefore, budget)
		}
	})

	t.Run("TightCacheFloorsAtOneWithoutOverflow", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "budget_8m.vdb")
		f := openTestColumnarFile(t, path)
		opts := Options{
			Durability:        DurabilityAsyncVisible,
			ResidentBytes:     8 << 20,
			MaxDocumentBytes:  16 << 10,
			MaxBatchDocuments: 8,
			BufferCount:       256,
			MaxKeyBytes:       256,
		}
		col, err := Create(f, opts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		defer func() {
			_ = col.Close()
			_ = f.Close()
		}()

		freeBefore := col.cache.DirtyPlacement().FreeZones
		budget, limited, err := col.macroSplitZoneBudget(1024)
		if err != nil {
			t.Fatalf("macroSplitZoneBudget: %v", err)
		}
		if !limited {
			t.Fatal("expected limited=true with live cache")
		}
		if budget != 1 && budget >= freeBefore {
			t.Fatalf("budget=%d must not exceed freeBefore=%d", budget, freeBefore)
		}
		if budget < 1 {
			t.Fatalf("budget=%d must be >= 1", budget)
		}
		t.Logf("%s", fmt.Sprintf("8MiB: freeZones=%d budget=%d maxTxPages=%d", freeBefore, budget, col.options.maxTransactionPages))
	})
}
