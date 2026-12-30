package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func openTestWideTable(t *testing.T, name string, specs []columnbatch.ColSpec) *durable.Table {
	t.Helper()
	path := filepath.Join(t.TempDir(), name+".vdb")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("OpenFile(%s): %v", path, err)
	}
	tbl, err := durable.Create(f, durable.Options{
		ColumnarCols: specs,
		Durability:   durable.DurabilitySync,
	})
	if err != nil {
		_ = f.Close()
		t.Fatalf("Create(%s): %v", name, err)
	}
	t.Cleanup(func() {
		_ = tbl.Close()
		_ = f.Close()
	})
	return tbl
}

func buildMultiPartLogBlock(
	rows int,
	baseTS int64,
	partIdx int,
	needleSvc string,
	needleBody string,
	injectNeedle bool,
) ([][]byte, *columnbatch.WideBatch) {
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		{Name: "body", Type: columnbatch.TypeBytes},
	}
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	keys := make([][]byte, rows)
	keyArena := make([]byte, rows*8)
	svcs := []string{"auth", "billing", "catalog", "gateway"}
	hosts := []string{"h1", "h2", "h3"}
	statuses := []int64{200, 200, 201, 404, 500, 503}

	baseID := int64(partIdx*rows + 1)
	for r := 0; r < rows; r++ {
		id := baseID + int64(r)
		off := r * 8
		binary.BigEndian.PutUint64(keyArena[off:off+8], uint64(id))
		keys[r] = keyArena[off : off+8 : off+8]

		wb.Cols[0].AppendWideInt64(id)
		wb.Cols[1].AppendWideInt64(baseTS + int64(r)*1000)
		if r%29 == 0 {
			wb.Cols[2].AppendWideNull()
		} else if injectNeedle && r == 50 {
			wb.Cols[2].AppendWideString(needleSvc)
		} else {
			wb.Cols[2].AppendWideString(svcs[(r+partIdx)%len(svcs)])
		}
		wb.Cols[3].AppendWideString(hosts[(r+partIdx)%len(hosts)])
		wb.Cols[4].AppendWideInt64(statuses[(r+partIdx)%len(statuses)])
		wb.Cols[5].AppendWideFloat64(1.5 + float64((r*7+partIdx)%50)*0.5)
		if injectNeedle && (r == 50 || r == rows-10) {
			wb.Cols[6].AppendWideString(needleBody)
		} else {
			wb.Cols[6].AppendWideString(fmt.Sprintf("ok request id=%d route=/api/v1/items/%d", id, r%32))
		}
	}
	wb.Rows = rows
	return keys, &wb
}

func TestFromMultiFileColumnarSkipAndCompressedExec(t *testing.T) {
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		{Name: "body", Type: columnbatch.TypeBytes},
	}
	schema := &ColumnarSchema{
		Columns: []string{"id", "ts", "service", "host", "status", "latency_ms", "body"},
		Types: []columnbatch.ColType{
			columnbatch.TypeInt64, columnbatch.TypeInt64, columnbatch.TypeBytes,
			columnbatch.TypeBytes, columnbatch.TypeInt64, columnbatch.TypeFloat64,
			columnbatch.TypeBytes,
		},
	}

	const numParts = 6
	const rowsPerPart = 2048
	const needle = "upstream_timeout connecting to backend pool"
	snaps := make([]*durable.Snapshot, numParts)
	for p := 0; p < numParts; p++ {
		tbl := openTestWideTable(t, fmt.Sprintf("part_%d", p), specs)
		baseTS := int64(p) * 3_600_000
		keys, wb := buildMultiPartLogBlock(rowsPerPart, baseTS, p, "billing", needle, p == 4)
		if err := tbl.PutColumnarWideBatch(keys, wb, []int{2, 3, 1}, []int{2, 3, 6}); err != nil {
			t.Fatalf("PutColumnarWideBatch part %d: %v", p, err)
		}
		sn, err := tbl.Snapshot()
		if err != nil {
			t.Fatalf("snapshot part %d: %v", p, err)
		}
		t.Cleanup(func() { _ = sn.Close() })
		snaps[p] = sn
	}

	// 1. Empty slice (0 snapshots) returns 0 rows cleanly.
	var exec Exec
	exec.Options.Workers = 4
	qEmpty := Select(Path("/id"))
	if err := qEmpty.RunInto(&exec, FromMultiFileColumnar(nil, schema)); err != nil {
		t.Fatalf("0-snapshot query: %v", err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("0-snapshot row count = %d, want 0", exec.Result.RowCount)
	}

	// 2. Single-row COUNT(*) with WHERE ts range + LIKE '%timeout%' fires BOTH min/max and VTT1 skips!
	qCount := Select(Count()).
		Where(And(
			Cmp("/ts", Ge, int64(3_600_000)),
			Cmp("/ts", Le, int64(5*3_600_000+1_000_000)),
			Like("/body", "%timeout%"),
		))
	if err := qCount.RunInto(&exec, FromMultiFileColumnar(snaps, schema)); err != nil {
		t.Fatalf("compressed count query: %v", err)
	}
	if exec.Result.RowCount != 1 {
		t.Fatalf("count RowCount = %d, want 1", exec.Result.RowCount)
	}
	cnt, _ := exec.Result.Columns[0].Cells[0].Int64()
	if cnt != 2 {
		t.Fatalf("LIKE timeout count = %d, want 2", cnt)
	}
	cs := exec.ColumnarCompressedStats()
	if cs.BlocksSkippedMinMax == 0 {
		t.Fatalf("expected min/max skips > 0, got %+v", cs)
	}
	if cs.BlocksSkippedVTT1 == 0 {
		t.Fatalf("expected VTT1 skips > 0, got %+v", cs)
	}
	if cs.BlocksScanned != 1 {
		t.Fatalf("expected only 1 block scanned (part 4), got %+v", cs)
	}
	if !exec.Stats.ColumnarScan || exec.Stats.DataSkippedStripes == 0 {
		t.Fatalf("expected ColumnarScan=true & DataSkippedStripes>0, got %+v", exec.Stats)
	}

	// 3. ILIKE case-insensitive substring across all partitions.
	qILike := Select(Count()).Where(ILike("/body", "%UPSTREAM_TIMEOUT%"))
	if err := qILike.RunInto(&exec, FromMultiFileColumnar(snaps, schema)); err != nil {
		t.Fatalf("ILIKE query: %v", err)
	}
	icnt, _ := exec.Result.Columns[0].Cells[0].Int64()
	if icnt != 2 {
		t.Fatalf("ILIKE count = %d, want 2", icnt)
	}
	if exec.ColumnarCompressedStats().BlocksSkippedVTT1 != numParts-1 {
		t.Fatalf("expected %d VTT1 skips for ILIKE, got %+v", numParts-1, exec.ColumnarCompressedStats())
	}

	// 4. Parallel GROUP BY across all partitions with status >= 500.
	qGroup := Select(Path("/service"), Count(), Max("/latency_ms")).
		Where(Cmp("/status", Ge, int64(500))).
		GroupBy("/service").
		OrderBy("/service", Asc)
	if err := qGroup.RunInto(&exec, FromMultiFileColumnar(snaps, schema)); err != nil {
		t.Fatalf("GROUP BY query: %v", err)
	}
	if exec.Result.RowCount < 4 {
		t.Fatalf("GROUP BY rows = %d, want >= 4", exec.Result.RowCount)
	}

	// 5. Unfiltered COUNT(*) answers in O(len(snaps)) with 0 blocks scanned.
	qAll := Select(Count())
	if err := qAll.RunInto(&exec, FromMultiFileColumnar(snaps, schema)); err != nil {
		t.Fatalf("COUNT(*) query: %v", err)
	}
	allCnt, _ := exec.Result.Columns[0].Cells[0].Int64()
	if allCnt != int64(numParts*rowsPerPart) {
		t.Fatalf("COUNT(*) = %d, want %d", allCnt, numParts*rowsPerPart)
	}
	if exec.ColumnarCompressedStats().BlocksScanned != 0 {
		t.Fatalf("expected 0 blocks scanned for unfiltered COUNT(*), got %+v", exec.ColumnarCompressedStats())
	}
}

func TestCompressedDictEquiJoinIntoMultiPartition(t *testing.T) {
	logSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		{Name: "body", Type: columnbatch.TypeBytes},
	}
	dimSpecs := []columnbatch.ColSpec{
		{Name: "name", Type: columnbatch.TypeBytes},
		{Name: "tier", Type: columnbatch.TypeInt64},
	}

	dimTbl := openTestWideTable(t, "services", dimSpecs)
	svcs := []string{"auth", "billing", "catalog", "gateway"}
	tiers := []int64{1, 1, 2, 3}
	var dimWB columnbatch.WideBatch
	dimWB.ResetSchema(dimSpecs...)
	dimKeys := make([][]byte, len(svcs))
	dimArena := make([]byte, len(svcs)*8)
	for i, s := range svcs {
		binary.BigEndian.PutUint64(dimArena[i*8:i*8+8], uint64(i+1))
		dimKeys[i] = dimArena[i*8 : i*8+8 : i*8+8]
		dimWB.Cols[0].AppendWideString(s)
		dimWB.Cols[1].AppendWideInt64(tiers[i])
	}
	dimWB.Rows = len(svcs)
	if err := dimTbl.PutColumnarWideBatch(dimKeys, &dimWB, []int{0}, []int{0}); err != nil {
		t.Fatalf("PutColumnarWideBatch dim: %v", err)
	}
	dimSnap, err := dimTbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer dimSnap.Close()

	// Build 4 fact partitions.
	factSnaps := make([]*durable.Snapshot, 4)
	var projectedIDs []int64
	expectedTierCount := map[int64]int64{}
	expectedTierSum := map[int64]float64{}
	svcToTier := map[string]int64{"auth": 1, "billing": 1, "catalog": 2, "gateway": 3}

	for p := 0; p < 4; p++ {
		tbl := openTestWideTable(t, fmt.Sprintf("facts_%d", p), logSpecs)
		baseTS := int64(p) * 3_600_000
		keys, wb := buildMultiPartLogBlock(512, baseTS, p, "billing", "ok", false)
		for r := 0; r < wb.Rows; r++ {
			ts := wb.Cols[1].I64[r]
			status := wb.Cols[4].I64[r]
			if ts >= 3_600_000 && status >= 500 && !wb.Cols[2].IsNull(r) {
				svc := string(wb.Cols[2].Bytes(r))
				if tier, ok := svcToTier[svc]; ok {
					expectedTierCount[tier]++
					if tier >= 2 {
						projectedIDs = append(projectedIDs, wb.Cols[0].I64[r])
					}
					expectedTierSum[tier] += wb.Cols[5].F64[r]
				}
			}
		}
		if err := tbl.PutColumnarWideBatch(keys, wb, []int{2, 3, 1}, []int{2, 3, 6}); err != nil {
			t.Fatalf("PutColumnarWideBatch fact %d: %v", p, err)
		}
		sn, err := tbl.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sn.Close() })
		factSnaps[p] = sn
	}

	var exec Exec
	defer exec.Release()
	spec := CompressedJoinSpec{
		FactSnaps: factSnaps,
		FactCol:   2,
		FactPreds: []CompressedPredicate{
			{Kind: PredInt64Range, Col: 1, LoI64: 3_600_000, HasLo: true},
			{Kind: PredInt64Range, Col: 4, LoI64: 500, HasLo: true},
		},
		DimSnaps:  []*durable.Snapshot{dimSnap},
		DimCol:    0,
		Grouped:   true,
		GroupSide: 1,
		GroupCol:  1,
		Outputs: []CompressedJoinOutput{
			{Header: "tier", Kind: JoinOutputGroupKey, Side: 1, Col: 1},
			{Header: "cnt", Kind: JoinOutputCountStar},
			{Header: "avg_lat", Kind: JoinOutputAvg, Side: 0, Col: 5},
		},
		Order:   []CompressedJoinOrder{{OutCol: 0, Desc: false}},
		Workers: 4,
	}
	run := func() {
		t.Helper()
		if _, handled, err := CompressedDictEquiJoinInto(&exec, spec); err != nil || !handled {
			t.Fatalf("join handled=%t err=%v", handled, err)
		}
	}
	run()
	if exec.ColumnarCompressedStats().BlocksSkippedMinMax != 1 {
		t.Fatalf("expected 1 skipped fact block (p=0), got %+v", exec.ColumnarCompressedStats())
	}
	if exec.Result.RowCount != len(expectedTierCount) {
		t.Fatalf("RowCount = %d, want %d", exec.Result.RowCount, len(expectedTierCount))
	}
	for r := 0; r < exec.Result.RowCount; r++ {
		tier, _ := exec.Result.Columns[0].Cells[r].Int64()
		cnt, _ := exec.Result.Columns[1].Cells[r].Int64()
		avg, _ := exec.Result.Columns[2].Cells[r].Float64()
		wantCnt := expectedTierCount[tier]
		wantAvg := expectedTierSum[tier] / float64(wantCnt)
		if cnt != wantCnt {
			t.Fatalf("tier %d cnt = %d, want %d", tier, cnt, wantCnt)
		}
		if math.Abs(avg-wantAvg) > 1e-9 {
			t.Fatalf("tier %d avg = %v, want %v", tier, avg, wantAvg)
		}
	}

	// Reuse the same workers for count-only, projection and empty builds.
	spec.Grouped = false
	spec.DimPreds = []CompressedPredicate{{Kind: PredInt64Range, Col: 1, LoI64: 2, HasLo: true}}
	spec.Outputs = []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}}
	run()
	if got, ok := exec.Result.Columns[0].Cells[0].Int64(); !ok || got != int64(len(projectedIDs)) || exec.Stats.JoinPairs != 0 || exec.ColumnarCompressedStats().JoinFreqFastPath == 0 {
		t.Fatalf("count=%d pairs=%d freqFast=%d want count=%d pairs=0", got, exec.Stats.JoinPairs, exec.ColumnarCompressedStats().JoinFreqFastPath, len(projectedIDs))
	}

	// Repeated dimension partitions give each selected fact row two matches.
	spec.DimSnaps = append(spec.DimSnaps, dimSnap)
	spec.Outputs = []CompressedJoinOutput{
		{Header: "id", Kind: JoinOutputGroupKey, Side: 0, Col: 0},
		{Header: "tier", Kind: JoinOutputGroupKey, Side: 1, Col: 1},
	}
	spec.HasLimit, spec.Limit, spec.Offset = true, 9, 3
	run()
	if exec.Result.RowCount != spec.Limit || exec.Stats.JoinPairs != uint64(2*len(projectedIDs)) {
		t.Fatalf("rows=%d pairs=%d want %d and %d", exec.Result.RowCount, exec.Stats.JoinPairs, spec.Limit, 2*len(projectedIDs))
	}
	for i, cell := range exec.Result.Columns[0].Cells {
		if id, ok := cell.Int64(); !ok || id != projectedIDs[(spec.Offset+i)/2] {
			t.Fatalf("row %d: unexpected fact id %d", i, id)
		}
		if tier, ok := exec.Result.Columns[1].Cells[i].Int64(); !ok || tier < 2 || tier > 3 {
			t.Fatalf("row %d: unexpected tier %d", i, tier)
		}
	}
	spec.DimPreds[0].LoI64 = 4
	spec.Offset = 0
	spec.Outputs = []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}}
	run()
	if got, ok := exec.Result.Columns[0].Cells[0].Int64(); !ok || got != 0 || exec.Stats.JoinPairs != 0 {
		t.Fatalf("empty dimension count=%d pairs=%d", got, exec.Stats.JoinPairs)
	}
}
