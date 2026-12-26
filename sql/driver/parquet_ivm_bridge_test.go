//go:build !noext

package driver

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/parquet"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

func sotaTestOrderSchema() storeio.VPK1Schema {
	return storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "uid", Kind: storeio.VPK1Int64},
			{Name: "amount", Kind: storeio.VPK1Int64},
			{Name: "score", Kind: storeio.VPK1Float64},
			{Name: "active", Kind: storeio.VPK1Bool},
			{Name: "tag", Kind: storeio.VPK1String},
		},
	}
}

func populateOrdersTable(t testing.TB, b *SOTASQLBridge, name string, leaves, rowsPerLeaf int) {
	t.Helper()
	if err := b.CreateVPKTable(name, sotaTestOrderSchema(), true); err != nil {
		t.Fatalf("CreateVPKTable(%s): %v", name, err)
	}
	for l := range leaves {
		ids := make([]int64, rowsPerLeaf)
		uids := make([]int64, rowsPerLeaf)
		amts := make([]int64, rowsPerLeaf)
		scores := make([]float64, rowsPerLeaf)
		actives := make([]bool, rowsPerLeaf)
		tags := make([][]byte, rowsPerLeaf)
		base := int64(l * rowsPerLeaf)
		for i := range rowsPerLeaf {
			id := base + int64(i)
			ids[i] = id
			uids[i] = id % 100
			amts[i] = (id*17)%1000 + 1
			scores[i] = float64(id%500) * 0.25
			actives[i] = (i & 1) == 0
			switch i % 4 {
			case 0:
				tags[i] = []byte("alpha")
			case 1:
				tags[i] = []byte("beta")
			case 2:
				tags[i] = []byte("gamma")
			default:
				tags[i] = []byte("delta")
			}
		}
		err := b.AppendVPKLeaf(name, []storeio.VPK1ColumnInput{
			{Ints: ids},
			{Ints: uids},
			{Ints: amts},
			{Floats: scores},
			{Bools: actives},
			{Strings: tags},
		})
		if err != nil {
			t.Fatalf("AppendVPKLeaf(%s, %d): %v", name, l, err)
		}
	}
}

func TestSOTASQLBridgeParquetRoundTripAndPruning(t *testing.T) {
	dir := t.TempDir()
	b, err := OpenSOTASQLBridge(dir)
	if err != nil {
		t.Fatalf("OpenSOTASQLBridge: %v", err)
	}
	defer b.Close()

	populateOrdersTable(t, b, "orders", 4, 1024)
	pqPath := filepath.Join(dir, "orders.parquet")

	res, err := b.ExecSOTASQL("COPY orders TO $1 WITH (ROW_GROUP_ROWS 512, CODEC LZ4_RAW)", pqPath)
	if err != nil {
		t.Fatalf("COPY TO parquet: %v", err)
	}
	if res.UsedEngine != "parquet" || res.RowsAffected != 4096 {
		t.Fatalf("unexpected COPY TO result: %+v", res)
	}

	// Verify round-trip COPY FROM creates table with exact row count & values.
	res, err = b.ExecSOTASQL("COPY orders_copy FROM $1", pqPath)
	if err != nil {
		t.Fatalf("COPY FROM parquet: %v", err)
	}
	if res.UsedEngine != "parquet" || res.RowsAffected != 4096 {
		t.Fatalf("unexpected COPY FROM result: %+v", res)
	}
	if got := b.TableBaseRows("orders_copy"); got != 4096 {
		t.Fatalf("orders_copy base rows = %d, want 4096", got)
	}

	// Pruned SELECT from read_parquet should skip most of the 8 row groups.
	res, err = b.ExecSOTASQL("SELECT id, amount, tag FROM read_parquet($1) WHERE id BETWEEN 2100 AND 2199", pqPath)
	if err != nil {
		t.Fatalf("SELECT read_parquet: %v", err)
	}
	if res.UsedEngine != "parquet" {
		t.Fatalf("engine = %q, want parquet", res.UsedEngine)
	}
	if res.ScanStats.RowGroupsTotal != 8 || res.ScanStats.RowGroupsPruned < 6 {
		t.Fatalf("expected >=6 of 8 row groups pruned, got %+v", res.ScanStats)
	}
	if res.ScanStats.ColumnsRead != 3 {
		t.Fatalf("expected 3 projected columns read, got %d", res.ScanStats.ColumnsRead)
	}
	if len(res.Rows) != 100 {
		t.Fatalf("rows = %d, want 100", len(res.Rows))
	}
	firstID := res.Rows[0][0].(int64)
	firstAmt := res.Rows[0][1].(int64)
	if firstID != 2100 || firstAmt != (2100*17)%1000+1 {
		t.Fatalf("first row = %v, want [2100 %d ...]", res.Rows[0], (2100*17)%1000+1)
	}
	lastID := res.Rows[99][0].(int64)
	if lastID != 2199 {
		t.Fatalf("last id = %d, want 2199", lastID)
	}

	// Verify copied table matches original FilterSumMVCC exactly.
	c1, s1, ok1 := b.FilterSumMVCC("orders", 0, 1000, 3000, 2, b.CurrentTxID())
	c2, s2, ok2 := b.FilterSumMVCC("orders_copy", 0, 1000, 3000, 2, b.CurrentTxID())
	if !ok1 || !ok2 || c1 != c2 || s1 != s2 {
		t.Fatalf("round-trip mismatch: orig=(%d,%d,%v) copy=(%d,%d,%v)", c1, s1, ok1, c2, s2, ok2)
	}

	// Warm 0 B/op, 0 allocs/op on ScanParquetInto.
	f, err := os.Open(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fi, _ := f.Stat()
	pr, err := parquet.OpenParquetReader(f, fi.Size())
	if err != nil {
		t.Fatal(err)
	}
	var batch parquet.ParquetBatch
	var sc parquet.ParquetScratch
	proj := []string{"id", "amount"}
	preds := []parquet.ParquetPredicate{{ColName: "id", HasMin: true, HasMax: true, MinInt: 2100, MaxInt: 2199}}
	if _, err := b.ScanParquetInto(pr, proj, preds, &batch, &sc); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(20, func() {
		_, err := b.ScanParquetInto(pr, proj, preds, &batch, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ScanParquetInto warm allocs = %.2f, want 0", allocs)
	}
}

func TestSOTASQLBridgeIVM1ParityAndZeroAlloc(t *testing.T) {
	b, err := OpenSOTASQLBridge(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// Orders: (id, uid, amount)
	if err := b.CreateVPKTable("orders", storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "uid", Kind: storeio.VPK1Int64},
			{Name: "amount", Kind: storeio.VPK1Int64},
		},
	}, true); err != nil {
		t.Fatal(err)
	}
	// Users: (id, region)
	if err := b.CreateVPKTable("users", storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "region", Kind: storeio.VPK1Int64},
		},
	}, true); err != nil {
		t.Fatal(err)
	}

	const nUsers = 50
	const nOrders = 500
	uIDs := make([]int64, nUsers)
	uRegs := make([]int64, nUsers)
	for i := range nUsers {
		uIDs[i] = int64(i)
		uRegs[i] = int64(i % 5)
	}
	if err := b.AppendVPKLeaf("users", []storeio.VPK1ColumnInput{{Ints: uIDs}, {Ints: uRegs}}); err != nil {
		t.Fatal(err)
	}
	oIDs := make([]int64, nOrders)
	oUIDs := make([]int64, nOrders)
	oAmts := make([]int64, nOrders)
	for i := range nOrders {
		oIDs[i] = int64(i)
		oUIDs[i] = int64(i % nUsers)
		oAmts[i] = int64((i*7)%100 + 10)
	}
	if err := b.AppendVPKLeaf("orders", []storeio.VPK1ColumnInput{{Ints: oIDs}, {Ints: oUIDs}, {Ints: oAmts}}); err != nil {
		t.Fatal(err)
	}

	// Ground truth map mirroring orders & users.
	orderUID := make(map[int64]int64, nOrders+10)
	orderAmt := make(map[int64]int64, nOrders+10)
	userReg := make(map[int64]int64, nUsers)
	for i := range nUsers {
		userReg[int64(i)] = int64(i % 5)
	}
	for i := range nOrders {
		orderUID[int64(i)] = oUIDs[i]
		orderAmt[int64(i)] = oAmts[i]
	}

	res, err := b.ExecSOTASQL("CREATE INCREMENTAL VIEW rev_by_region FROM orders JOIN users ON orders.uid = users.id GROUP BY users.region SUM orders.amount TOP 5")
	if err != nil {
		t.Fatalf("CREATE INCREMENTAL VIEW: %v", err)
	}
	if res.UsedEngine != "ivm1" {
		t.Fatalf("engine = %q, want ivm1", res.UsedEngine)
	}

	checkParity := func(label string) {
		t.Helper()
		type agg struct {
			cnt, sum, min, max int64
		}
		want := make(map[int64]*agg)
		for oid, uid := range orderUID {
			reg, ok := userReg[uid]
			if !ok {
				continue
			}
			v := orderAmt[oid]
			a := want[reg]
			if a == nil {
				want[reg] = &agg{cnt: 1, sum: v, min: v, max: v}
			} else {
				a.cnt++
				a.sum += v
				if v < a.min {
					a.min = v
				}
				if v > a.max {
					a.max = v
				}
			}
		}
		got, err := b.ExecSOTASQL("SELECT * FROM rev_by_region")
		if err != nil {
			t.Fatalf("%s SELECT view: %v", label, err)
		}
		if got.UsedEngine != "ivm1" || len(got.Rows) != len(want) {
			t.Fatalf("%s rows=%d want=%d engine=%s", label, len(got.Rows), len(want), got.UsedEngine)
		}
		for _, r := range got.Rows {
			gk := r[0].(int64)
			a := want[gk]
			if a == nil {
				t.Fatalf("%s unexpected group %d", label, gk)
			}
			if r[1].(int64) != a.cnt || r[2].(int64) != a.sum || r[4].(int64) != a.min || r[5].(int64) != a.max {
				t.Fatalf("%s group %d mismatch: got=%v want=%+v", label, gk, r, *a)
			}
		}
	}

	checkParity("initial")

	// INSERT delta through SQL.
	if _, err := b.ExecSOTASQL("INSERT INTO orders (id, uid, amount) VALUES (500, 3, 9999)"); err != nil {
		t.Fatal(err)
	}
	orderUID[500] = 3
	orderAmt[500] = 9999
	checkParity("after-insert")

	// UPDATE delta through SQL (changes amount on order 10 and region on user 3).
	if _, err := b.ExecSOTASQL("UPDATE orders SET amount = $1 WHERE id = $2", 5000, 10); err != nil {
		t.Fatal(err)
	}
	orderAmt[10] = 5000
	checkParity("after-order-update")

	if _, err := b.ExecSOTASQL("UPDATE users SET region = $1 WHERE id = $2", 4, 3); err != nil {
		t.Fatal(err)
	}
	userReg[3] = 4
	checkParity("after-user-region-move")

	// DELETE delta through SQL (including deleting the high outlier order 500!).
	if _, err := b.ExecSOTASQL("DELETE FROM orders WHERE id = $1", 500); err != nil {
		t.Fatal(err)
	}
	delete(orderUID, 500)
	delete(orderAmt, 500)
	checkParity("after-delete-max")

	// Warm 0 B/op, 0 allocs/op on ApplyIVMDelta + ReadIVMTopK.
	var dA query.ZSetBatch
	dA.Update(1, 0, 10, 1, 0, 10) // no-op warm check
	dA.Insert(1, 0, 100)
	var dDel query.ZSetBatch
	dDel.Delete(1, 0, 100)
	// Warm once.
	if err := b.ApplyIVMDelta("rev_by_region", &dA, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.ApplyIVMDelta("rev_by_region", &dDel, nil); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if err := b.ApplyIVMDelta("rev_by_region", &dA, nil); err != nil {
			t.Fatal(err)
		}
		if err := b.ApplyIVMDelta("rev_by_region", &dDel, nil); err != nil {
			t.Fatal(err)
		}
		if _, ok := b.ReadIVMTopK("rev_by_region"); !ok {
			t.Fatal("missing view")
		}
	})
	if allocs != 0 {
		t.Fatalf("ApplyIVMDelta+ReadIVMTopK warm allocs = %.2f, want 0", allocs)
	}
	checkParity("after-zeroalloc-roundtrip")
}

func TestSOTASQLBridgeDML1MVCCSnapshotAndCompact(t *testing.T) {
	b, err := OpenSOTASQLBridge(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	populateOrdersTable(t, b, "orders", 3, 1000)

	snap0 := b.BeginMVCCSnapshot()
	wantCnt0, wantSum0, _ := b.FilterSumMVCC("orders", 0, 100, 199, 2, snap0)

	// Read original value at pk=150.
	res0, err := b.ExecSOTASQL("SELECT amount FROM orders WHERE id = $1", 150)
	if err != nil || len(res0.Rows) != 1 || res0.UsedEngine != "dml1" {
		t.Fatalf("point select before update: res=%+v err=%v", res0, err)
	}
	origAmt := res0.Rows[0][0].(int64)

	// UPDATE pk=150 to 999999 and DELETE pk=151.
	resUpd, err := b.ExecSOTASQL("UPDATE orders SET amount = $1 WHERE id = $2", 999999, 150)
	if err != nil || resUpd.UsedEngine != "dml1" {
		t.Fatalf("UPDATE failed: res=%+v err=%v", resUpd, err)
	}
	resDel151, err := b.ExecSOTASQL("SELECT amount FROM orders WHERE id = $1", 151)
	if err != nil || len(resDel151.Rows) != 1 {
		t.Fatalf("read pk=151 failed: %v", err)
	}
	delAmt := resDel151.Rows[0][0].(int64)

	if _, err := b.ExecSOTASQL("DELETE FROM orders WHERE id = $1", 151); err != nil {
		t.Fatalf("DELETE failed: %v", err)
	}

	// Old snapshot MUST still see pre-update/pre-delete state!
	oldPoint, err := b.ExecSOTASQL("SELECT amount FROM orders WHERE id = 150 AT SNAPSHOT $1", snap0)
	if err != nil || oldPoint.Rows[0][0].(int64) != origAmt {
		t.Fatalf("old snapshot point mismatch: got=%+v want=%d err=%v", oldPoint, origAmt, err)
	}
	oldAgg, err := b.ExecSOTASQL("SELECT COUNT(*), SUM(amount) FROM orders WHERE id BETWEEN 100 AND 199 AT SNAPSHOT $1", snap0)
	if err != nil || oldAgg.Rows[0][0].(int64) != wantCnt0 || oldAgg.Rows[0][1].(int64) != wantSum0 {
		t.Fatalf("old snapshot agg mismatch: got=%+v want=(%d,%d) err=%v", oldAgg, wantCnt0, wantSum0, err)
	}

	// Current snapshot MUST see post-update/post-delete state!
	newPoint, err := b.ExecSOTASQL("SELECT amount FROM orders WHERE id = 150")
	if err != nil || newPoint.Rows[0][0].(int64) != 999999 {
		t.Fatalf("new snapshot point mismatch: got=%+v err=%v", newPoint, err)
	}
	gonePoint, err := b.ExecSOTASQL("SELECT amount FROM orders WHERE id = 151")
	if err != nil || len(gonePoint.Rows) != 0 {
		t.Fatalf("deleted row visible in new snapshot: %+v err=%v", gonePoint, err)
	}
	wantCnt1 := wantCnt0 - 1
	wantSum1 := wantSum0 - origAmt + 999999 - delAmt
	newAgg, err := b.ExecSOTASQL("SELECT COUNT(*), SUM(amount) FROM orders WHERE id BETWEEN 100 AND 199")
	if err != nil || newAgg.Rows[0][0].(int64) != wantCnt1 || newAgg.Rows[0][1].(int64) != wantSum1 {
		t.Fatalf("new snapshot agg mismatch: got=%+v want=(%d,%d) err=%v", newAgg, wantCnt1, wantSum1, err)
	}

	// COMPACT orders and verify post-compaction parity.
	cmpRes, err := b.ExecSOTASQL("COMPACT orders")
	if err != nil || cmpRes.RowsAffected != 2999 {
		t.Fatalf("COMPACT orders: res=%+v err=%v", cmpRes, err)
	}
	postAgg, err := b.ExecSOTASQL("SELECT COUNT(*), SUM(amount) FROM orders WHERE id BETWEEN 100 AND 199")
	if err != nil || postAgg.Rows[0][0].(int64) != wantCnt1 || postAgg.Rows[0][1].(int64) != wantSum1 {
		t.Fatalf("post-compact agg mismatch: got=%+v want=(%d,%d) err=%v", postAgg, wantCnt1, wantSum1, err)
	}

	// Warm 0 B/op, 0 allocs/op on FilterSumMVCC and GetInt64MVCC.
	snap := b.CurrentTxID()
	b.FilterSumMVCC("orders", 0, 100, 199, 2, snap)
	b.GetInt64MVCC("orders", 150, 2, snap)
	allocs := testing.AllocsPerRun(50, func() {
		_, _, ok := b.FilterSumMVCC("orders", 0, 100, 199, 2, snap)
		if !ok {
			t.Fatal("FilterSumMVCC failed")
		}
		_, _, _, found := b.GetInt64MVCC("orders", 150, 2, snap)
		if !found {
			t.Fatal("GetInt64MVCC failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("DML1 MVCC warm allocs = %.2f, want 0", allocs)
	}
}

func TestSOTASQLBridgeHCS1AccuracyAndZeroAlloc(t *testing.T) {
	b, err := OpenSOTASQLBridge(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	if err := b.CreateVPKTable("metrics", storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "val", Kind: storeio.VPK1Int64},
		},
	}, true); err != nil {
		t.Fatal(err)
	}

	const leaves = 4
	const rowsPerLeaf = 16384
	const totalRows = leaves * rowsPerLeaf
	exactDistinct := make(map[int64]struct{}, 10000)
	allVals := make([]int64, 0, totalRows)
	for l := range leaves {
		ids := make([]int64, rowsPerLeaf)
		vals := make([]int64, rowsPerLeaf)
		base := int64(l * rowsPerLeaf)
		for i := range rowsPerLeaf {
			id := base + int64(i)
			v := (id*31 + 7) % 10000 // 10,000 exact distinct values in [0, 9999]
			ids[i] = id
			vals[i] = v
			exactDistinct[v] = struct{}{}
			allVals = append(allVals, v)
		}
		if err := b.AppendVPKLeaf("metrics", []storeio.VPK1ColumnInput{{Ints: ids}, {Ints: vals}}); err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(allVals)
	wantDistinct := float64(len(exactDistinct))
	wantP99 := float64(allVals[int(float64(len(allVals)-1)*0.99)])

	// Cold call merges all 4 leaf HCS1 bundles.
	resCold, err := b.ExecSOTASQL("SELECT APPROX_COUNT_DISTINCT(val), APPROX_QUANTILE(val, 0.99) FROM metrics")
	if err != nil {
		t.Fatalf("HCS1 select: %v", err)
	}
	if resCold.UsedEngine != "hcs1" {
		t.Fatalf("engine = %q, want hcs1", resCold.UsedEngine)
	}
	gotDist := float64(resCold.Rows[0][0].(uint64))
	gotP99 := float64(resCold.Rows[0][1].(int64))
	distErr := math.Abs(gotDist-wantDistinct) / wantDistinct
	p99Err := math.Abs(gotP99-wantP99) / 10000.0
	if distErr > 0.05 {
		t.Fatalf("HLL++ error too high: got=%.0f want=%.0f (%.2f%%)", gotDist, wantDistinct, distErr*100)
	}
	if p99Err > 0.03 {
		t.Fatalf("KLL p99 error too high: got=%.0f want=%.0f (%.2f%%)", gotP99, wantP99, p99Err*100)
	}

	// Warm repeat MUST hit cache with FromCache == true and 0 B/op, 0 allocs/op.
	resWarm, err := b.ExecSOTASQL("SELECT APPROX_COUNT_DISTINCT(val), APPROX_QUANTILE(val, 0.99) FROM metrics")
	if err != nil || !resWarm.FromCache {
		t.Fatalf("expected cache hit on warm HCS1 select: res=%+v err=%v", resWarm, err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		_, _, ok, cached, err := b.ApproxDistinctAndQuantile("metrics", "val", 0.99)
		if err != nil || !ok || !cached {
			t.Fatalf("warm sketch failed: ok=%v cached=%v err=%v", ok, cached, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ApproxDistinctAndQuantile warm allocs = %.2f, want 0", allocs)
	}
}

// ============================================================================
// Benchmarks
// ============================================================================

func BenchmarkSOTAParquetCopyAndPrunedScan(b *testing.B) {
	dir := b.TempDir()
	br, err := OpenSOTASQLBridge(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()

	populateOrdersTable(b, br, "orders", 8, 8192) // 65,536 rows
	pqPath := filepath.Join(dir, "orders_bench.parquet")
	if _, err := br.ExecSOTASQL("COPY orders TO $1 WITH (ROW_GROUP_ROWS 4096, CODEC LZ4_RAW)", pqPath); err != nil {
		b.Fatal(err)
	}
	f, err := os.Open(pqPath)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	fi, _ := f.Stat()
	pr, err := parquet.OpenParquetReader(f, fi.Size())
	if err != nil {
		b.Fatal(err)
	}
	var batch parquet.ParquetBatch
	var sc parquet.ParquetScratch
	proj := []string{"id", "amount"}
	preds := []parquet.ParquetPredicate{{ColName: "id", HasMin: true, HasMax: true, MinInt: 28672, MaxInt: 32767}} // 1 of 16 row groups

	b.ReportAllocs()
	b.ResetTimer()
	var stats parquet.ParquetScanStats
	for range b.N {
		stats, err = br.ScanParquetInto(pr, proj, preds, &batch, &sc)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(stats.RowGroupsPruned)/float64(max(stats.RowGroupsTotal, 1))*100.0, "pruned%")
	b.ReportMetric(float64(stats.RowsScanned)/b.Elapsed().Seconds()*float64(b.N), "rows/s")
}

func BenchmarkSOTAIVM1DeltaVsRecompute(b *testing.B) {
	const nUsers = 1000
	const nOrders = 100000

	ordersUID := make([]int64, nOrders)
	ordersAmt := make([]int64, nOrders)
	usersReg := make([]int64, nUsers)
	for i := range nUsers {
		usersReg[i] = int64(i % 16)
	}
	for i := range nOrders {
		ordersUID[i] = int64(i % nUsers)
		ordersAmt[i] = int64((i*13)%1000 + 1)
	}

	br, err := OpenSOTASQLBridge(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()

	_ = br.CreateVPKTable("users", storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{{Name: "id", Kind: storeio.VPK1Int64}, {Name: "region", Kind: storeio.VPK1Int64}},
	}, true)
	uIDs := make([]int64, nUsers)
	for i := range nUsers {
		uIDs[i] = int64(i)
	}
	_ = br.AppendVPKLeaf("users", []storeio.VPK1ColumnInput{{Ints: uIDs}, {Ints: usersReg}})

	_ = br.CreateVPKTable("orders", storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "uid", Kind: storeio.VPK1Int64},
			{Name: "amount", Kind: storeio.VPK1Int64},
		},
	}, true)
	oIDs := make([]int64, nOrders)
	for i := range nOrders {
		oIDs[i] = int64(i)
	}
	_ = br.AppendVPKLeaf("orders", []storeio.VPK1ColumnInput{{Ints: oIDs}, {Ints: ordersUID}, {Ints: ordersAmt}})

	if _, err := br.ExecSOTASQL("CREATE INCREMENTAL VIEW rev FROM orders JOIN users ON orders.uid = users.id GROUP BY users.region SUM orders.amount TOP 10"); err != nil {
		b.Fatal(err)
	}

	var deltaAdd, deltaSub query.ZSetBatch
	for i := range 10 {
		uid := int64(i * 17 % nUsers)
		amt := int64(500 + i)
		deltaAdd.Insert(uid, 0, amt)
		deltaSub.Delete(uid, 0, amt)
	}
	_ = br.ApplyIVMDelta("rev", &deltaAdd, nil)
	_ = br.ApplyIVMDelta("rev", &deltaSub, nil)

	b.Run("IVM1_10row_delta", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_ = br.ApplyIVMDelta("rev", &deltaAdd, nil)
			_ = br.ApplyIVMDelta("rev", &deltaSub, nil)
		}
	})
	b.Run("FullRecompute_100k", func(b *testing.B) {
		sums := make([]int64, 16)
		b.ReportAllocs()
		for range b.N {
			clear(sums)
			for i := range nOrders {
				reg := usersReg[ordersUID[i]]
				sums[reg] += ordersAmt[i]
			}
			_ = sums[0]
		}
	})
}

func BenchmarkSOTADML1MVCCUpdateAndScan(b *testing.B) {
	b.Run("DML1_Update_O1", func(b *testing.B) {
		br, err := OpenSOTASQLBridge(b.TempDir())
		if err != nil {
			b.Fatal(err)
		}
		defer br.Close()
		populateOrdersTable(b, br, "orders", 1, 65536)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			pk := int64(i & 65535)
			if _, err := br.UpdateInt64MVCC("orders", pk, 2, int64(i)); err != nil {
				b.Fatal(err)
			}
		}
	})

	br, err := OpenSOTASQLBridge(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()
	populateOrdersTable(b, br, "orders", 1, 65536)
	for i := range 100 {
		if _, err := br.UpdateInt64MVCC("orders", int64(i*650), 2, int64(9000+i)); err != nil {
			b.Fatal(err)
		}
	}
	snap := br.CurrentTxID()

	b.Run("DML1_FilterSumMVCC_65k_100dirty", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _, ok := br.FilterSumMVCC("orders", 0, 0, 65535, 2, snap)
			if !ok {
				b.Fatal("FilterSumMVCC failed")
			}
		}
		b.ReportMetric(65536.0*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	b.Run("FullLeafRewrite_65k", func(b *testing.B) {
		br.mu.Lock()
		tbl := br.tableLocked("orders")
		leaf := tbl.leaves[0]
		var out []byte
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var err error
			out, _, err = leaf.patch.CompactToVPK1Into(&leaf.view, tbl.schema, true, snap, out[:0], &tbl.encScratch)
			if err != nil {
				br.mu.Unlock()
				b.Fatal(err)
			}
		}
		br.mu.Unlock()
	})
}

func BenchmarkSOTAHCS1LeafMergeAndWarm(b *testing.B) {
	br, err := OpenSOTASQLBridge(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()

	if err := br.CreateVPKTable("metrics", storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "val", Kind: storeio.VPK1Int64},
		},
	}, true); err != nil {
		b.Fatal(err)
	}
	for l := range 4 {
		ids := make([]int64, 16384)
		vals := make([]int64, 16384)
		base := int64(l * 16384)
		for i := range 16384 {
			ids[i] = base + int64(i)
			vals[i] = (ids[i]*31 + 7) % 10000
		}
		if err := br.AppendVPKLeaf("metrics", []storeio.VPK1ColumnInput{{Ints: ids}, {Ints: vals}}); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("HCS1_FreshMerge4Leaves", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, _, ok, err := br.MergeLeafSketches("metrics", "val", 0.99); err != nil || !ok {
				b.Fatalf("MergeLeafSketches: ok=%v err=%v", ok, err)
			}
		}
	})

	_, _, _, _, _ = br.ApproxDistinctAndQuantile("metrics", "val", 0.99)
	b.Run("HCS1_WarmCached", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_, _, ok, cached, err := br.ApproxDistinctAndQuantile("metrics", "val", 0.99)
			if err != nil || !ok || !cached {
				b.Fatalf("ApproxDistinctAndQuantile: ok=%v cached=%v err=%v", ok, cached, err)
			}
		}
	})
}
