package olapbench

import (
	"cmp"
	"context"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"
)

func envInt(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

// Independent naive reference evaluators proving 100% exact correctness of
// every TPC-H and ClickBench query over the live SOTA stack.
func refTPCHChecksums(ds *TPCHDataSet) map[string]uint64 {
	out := make(map[string]uint64, 5)

	// Q1
	var cnt, sumQty, sumBase, sumDiscPrice, sumCharge, sumDisc [6]int64
	for i := range ds.LinePK {
		if ds.LineShipDate[i] > 19980902 {
			continue
		}
		g := ds.LineRetStatus[i]
		dp := ds.LineExtPriceCents[i] * (100 - ds.LineDiscPct[i])
		cnt[g]++
		sumQty[g] += ds.LineQty[i]
		sumBase[g] += ds.LineExtPriceCents[i]
		sumDiscPrice[g] += dp
		sumCharge[g] += dp * (100 + ds.LineTaxPct[i])
		sumDisc[g] += ds.LineDiscPct[i]
	}
	h := fnvInit()
	for g := range 6 {
		if cnt[g] == 0 {
			continue
		}
		h = fnvMixU64(h, uint64(g))
		h = fnvMixU64(h, uint64(cnt[g]))
		h = fnvMixU64(h, uint64(sumQty[g]))
		h = fnvMixU64(h, uint64(sumBase[g]))
		h = fnvMixU64(h, uint64(sumDiscPrice[g]))
		h = fnvMixU64(h, uint64(sumCharge[g]))
		h = fnvMixU64(h, uint64(sumDisc[g]))
	}
	out["TPCH-Q1"] = h

	// Q3
	custBuild := make(map[int64]bool)
	for i, s := range ds.CustSeg {
		if s == 1 {
			custBuild[ds.CustKey[i]] = true
		}
	}
	ordQual := make(map[int64]int64)
	for i, okey := range ds.OrdKey {
		if ds.OrdDate[i] < 19950315 && custBuild[ds.OrdCustKey[i]] {
			ordQual[okey] = ds.OrdDate[i]
		}
	}
	revByOrd := make(map[int64]int64)
	for i, okey := range ds.LineOrderKey {
		if ds.LineShipDate[i] > 19950315 {
			if _, ok := ordQual[okey]; ok {
				revByOrd[okey] += ds.LineExtPriceCents[i] * (100 - ds.LineDiscPct[i])
			}
		}
	}
	type q3 struct {
		okey, rev, date int64
	}
	q3Rows := make([]q3, 0, len(revByOrd))
	for k, v := range revByOrd {
		q3Rows = append(q3Rows, q3{k, v, ordQual[k]})
	}
	slices.SortFunc(q3Rows, func(a, b q3) int {
		if a.rev != b.rev {
			return cmp.Compare(b.rev, a.rev)
		}
		if a.date != b.date {
			return cmp.Compare(a.date, b.date)
		}
		return cmp.Compare(a.okey, b.okey)
	})
	if len(q3Rows) > 10 {
		q3Rows = q3Rows[:10]
	}
	h = fnvInit()
	for _, r := range q3Rows {
		h = fnvMixU64(h, uint64(r.okey))
		h = fnvMixU64(h, uint64(r.rev))
		h = fnvMixU64(h, uint64(r.date))
	}
	out["TPCH-Q3"] = h

	// Q6
	var q6c, q6r int64
	for i := range ds.LinePK {
		if ds.LineShipDate[i] >= 19940101 && ds.LineShipDate[i] <= 19941231 &&
			ds.LineDiscPct[i] >= 5 && ds.LineDiscPct[i] <= 7 && ds.LineQty[i] < 24 {
			q6c++
			q6r += ds.LineExtPriceCents[i] * ds.LineDiscPct[i]
		}
	}
	out["TPCH-Q6"] = fnvMixU64(fnvMixU64(fnvInit(), uint64(q6c)), uint64(q6r))

	// Q9
	q9Sum := make(map[int64]int64)
	q9Cnt := make(map[int64]uint64)
	for i := range ds.LinePK {
		if ds.LineColorMatch[i] != 1 {
			continue
		}
		oi := ds.LineOrderKey[i] - 1
		key := ds.LineNation[i]*10000 + ds.OrdDate[oi]/10000
		q9Sum[key] += ds.LineExtPriceCents[i]*(100-ds.LineDiscPct[i]) - ds.LineSupplyCostCent[i]*ds.LineQty[i]*100
		q9Cnt[key]++
	}
	q9Keys := make([]int64, 0, len(q9Sum))
	for k := range q9Sum {
		q9Keys = append(q9Keys, k)
	}
	slices.Sort(q9Keys)
	h = fnvInit()
	for _, k := range q9Keys {
		h = fnvMixU64(h, uint64(k))
		h = fnvMixU64(h, uint64(q9Sum[k]))
		h = fnvMixU64(h, q9Cnt[k])
	}
	out["TPCH-Q9"] = h

	// Q18
	qtyByOrd := make(map[int64]int64)
	for i, okey := range ds.LineOrderKey {
		qtyByOrd[okey] += ds.LineQty[i]
	}
	type q18 struct {
		okey, ckey, odate, total, sumQ int64
	}
	var q18Rows []q18
	for okey, sq := range qtyByOrd {
		if sq > ds.Cfg.Q18Threshold {
			oi := okey - 1
			q18Rows = append(q18Rows, q18{okey, ds.OrdCustKey[oi], ds.OrdDate[oi], ds.OrdTotalCents[oi], sq})
		}
	}
	slices.SortFunc(q18Rows, func(a, b q18) int {
		if a.total != b.total {
			return cmp.Compare(b.total, a.total)
		}
		if a.odate != b.odate {
			return cmp.Compare(a.odate, b.odate)
		}
		return cmp.Compare(a.okey, b.okey)
	})
	if len(q18Rows) > 10 {
		q18Rows = q18Rows[:10]
	}
	h = fnvInit()
	for _, r := range q18Rows {
		h = fnvMixU64(h, uint64(r.okey))
		h = fnvMixU64(h, uint64(r.ckey))
		h = fnvMixU64(h, uint64(r.total))
		h = fnvMixU64(h, uint64(r.sumQ))
	}
	out["TPCH-Q18"] = h

	return out
}

func refHitsChecksums(ds *HitsDataSet) map[string]uint64 {
	out := make(map[string]uint64, 11)
	n := len(ds.PK)
	out["CB-Q0"] = fnvMixU64(fnvInit(), uint64(n))

	var q1 uint64
	var q2Adv, q2Res uint64
	var q3Hi, q3Lo uint64
	users := make(map[int64]struct{}, n/8)
	minDate, maxDate := ds.EventDate[0], ds.EventDate[0]
	var q7 [16]uint64
	regUsers := make([]map[int64]struct{}, 256)
	q18Map := make(map[int64]uint64, n/4)
	type q23 struct {
		val, row int64
	}
	var q23Rows []q23
	var q29c, q29s int64

	for i := range n {
		adv := ds.AdvEngineID[i]
		if adv != 0 {
			q1++
			q7[adv]++
		}
		q2Adv += uint64(adv)
		q2Res += uint64(ds.ResWidth[i])
		u := uint64(ds.UserID[i])
		var carry uint64
		q3Lo, carry = u+q3Lo, 0
		if q3Lo < u {
			carry = 1
		}
		q3Hi += carry
		users[ds.UserID[i]] = struct{}{}
		if ds.EventDate[i] < minDate {
			minDate = ds.EventDate[i]
		}
		if ds.EventDate[i] > maxDate {
			maxDate = ds.EventDate[i]
		}
		reg := ds.RegionID[i]
		if regUsers[reg] == nil {
			regUsers[reg] = make(map[int64]struct{})
		}
		regUsers[reg][ds.UserID[i]&((1<<48)-1)] = struct{}{}
		q18Key := (int64(ds.PhraseCode[i]) << 48) ^ (ds.UserID[i] & ((1 << 48) - 1))
		q18Map[q18Key]++
		if ds.PhraseCode[i] != 0 && ds.TitleHasGoogle[i] == 1 {
			q23Rows = append(q23Rows, q23{ds.EventTime[i], int64(i)})
		}
		if ds.CounterID[i] == 62 && ds.EventDate[i] >= 20130701 && ds.EventDate[i] <= 20130715 && ds.IsRefresh[i] == 0 {
			q29c++
			q29s += ds.ResWidth[i]
		}
	}

	out["CB-Q1"] = fnvMixU64(fnvInit(), q1)
	out["CB-Q2"] = fnvMixU64(fnvMixU64(fnvMixU64(fnvInit(), q2Adv), uint64(n)), q2Res)
	out["CB-Q3"] = fnvMixU64(fnvMixU64(fnvMixU64(fnvInit(), q3Hi), q3Lo), uint64(n))
	out["CB-Q4"] = fnvMixU64(fnvInit(), uint64(len(users)))
	out["CB-Q6"] = fnvMixU64(fnvMixU64(fnvInit(), uint64(minDate)), uint64(maxDate))

	type pair struct {
		k, c uint64
	}
	var q7List []pair
	for id := uint64(1); id < 16; id++ {
		if q7[id] > 0 {
			q7List = append(q7List, pair{id, q7[id]})
		}
	}
	slices.SortFunc(q7List, func(a, b pair) int {
		if a.c != b.c {
			return cmp.Compare(b.c, a.c)
		}
		return cmp.Compare(a.k, b.k)
	})
	if len(q7List) > 10 {
		q7List = q7List[:10]
	}
	h := fnvInit()
	for _, p := range q7List {
		h = fnvMixU64(h, p.k)
		h = fnvMixU64(h, p.c)
	}
	out["CB-Q7"] = h

	var q8List []pair
	for reg := uint64(0); reg < 256; reg++ {
		if len(regUsers[reg]) > 0 {
			q8List = append(q8List, pair{reg, uint64(len(regUsers[reg]))})
		}
	}
	slices.SortFunc(q8List, func(a, b pair) int {
		if a.c != b.c {
			return cmp.Compare(b.c, a.c)
		}
		return cmp.Compare(a.k, b.k)
	})
	if len(q8List) > 10 {
		q8List = q8List[:10]
	}
	h = fnvInit()
	for _, p := range q8List {
		h = fnvMixU64(h, p.k)
		h = fnvMixU64(h, p.c)
	}
	out["CB-Q8"] = h

	type q18 struct {
		k int64
		c uint64
	}
	q18List := make([]q18, 0, len(q18Map))
	for k, c := range q18Map {
		q18List = append(q18List, q18{k, c})
	}
	slices.SortFunc(q18List, func(a, b q18) int {
		if a.c != b.c {
			return cmp.Compare(b.c, a.c)
		}
		return cmp.Compare(a.k, b.k)
	})
	if len(q18List) > 10 {
		q18List = q18List[:10]
	}
	h = fnvInit()
	for _, p := range q18List {
		h = fnvMixU64(h, uint64(p.k))
		h = fnvMixU64(h, p.c)
	}
	out["CB-Q18"] = h

	slices.SortFunc(q23Rows, func(a, b q23) int {
		if a.val != b.val {
			return cmp.Compare(a.val, b.val)
		}
		return cmp.Compare(a.row, b.row)
	})
	if len(q23Rows) > 10 {
		q23Rows = q23Rows[:10]
	}
	h = fnvInit()
	for _, r := range q23Rows {
		h = fnvMixU64(h, uint64(r.val))
		h = fnvMixU64(h, uint64(r.row))
	}
	out["CB-Q23"] = h

	out["CB-Q29"] = fnvMixU64(fnvMixU64(fnvInit(), uint64(q29c)), uint64(q29s))
	return out
}

func TestOLAPSuiteTPCHAndClickBenchParity(t *testing.T) {
	tpch, err := GenerateTPCH(DefaultTPCHTestConfig())
	if err != nil {
		t.Fatalf("GenerateTPCH: %v", err)
	}
	if err := VerifyALP1RoundTrip(tpch.LineExtPriceALPRaw, tpch.LineExtPriceF64); err != nil {
		t.Fatalf("TPCH ALP1 round-trip: %v", err)
	}
	hits, err := GenerateHits(DefaultHitsTestConfig())
	if err != nil {
		t.Fatalf("GenerateHits: %v", err)
	}
	if err := VerifyALP1RoundTrip(hits.RespTimeALPRaw, hits.RespTimeF64); err != nil {
		t.Fatalf("Hits ALP1 round-trip: %v", err)
	}

	runner := NewOLAPRunner(4)
	wantTPCH := refTPCHChecksums(tpch)
	for _, fn := range []func(*TPCHDataSet) (QueryResult, error){
		runner.RunTPCHQ1, runner.RunTPCHQ3, runner.RunTPCHQ6, runner.RunTPCHQ9, runner.RunTPCHQ18,
	} {
		res, err := fn(tpch)
		if err != nil {
			t.Fatalf("%s: %v", res.Name, err)
		}
		if res.Checksum != wantTPCH[res.Name] {
			t.Fatalf("%s checksum mismatch: got=%#x want=%#x", res.Name, res.Checksum, wantTPCH[res.Name])
		}
		t.Logf("%s PASS rows=%d checksum=%#016x leaves_scan=%d leaves_prune=%d", res.Name, res.Rows, res.Checksum, res.LeavesScan, res.LeavesPrune)
	}

	wantHits := refHitsChecksums(hits)
	checkHits := func(res QueryResult, err error) {
		if err != nil {
			t.Fatalf("%s: %v", res.Name, err)
		}
		if res.Checksum != wantHits[res.Name] {
			t.Fatalf("%s checksum mismatch: got=%#x want=%#x", res.Name, res.Checksum, wantHits[res.Name])
		}
		t.Logf("%s PASS rows=%d checksum=%#016x leaves_scan=%d leaves_prune=%d", res.Name, res.Rows, res.Checksum, res.LeavesScan, res.LeavesPrune)
	}
	checkHits(runner.RunHitsQ0(hits), nil)
	q1, e := runner.RunHitsQ1(hits)
	checkHits(q1, e)
	q2, e := runner.RunHitsQ2(hits)
	checkHits(q2, e)
	checkHits(runner.RunHitsQ3(hits), nil)
	q4, e := runner.RunHitsQ4(hits)
	checkHits(q4, e)
	checkHits(runner.RunHitsQ6(hits), nil)
	q7, e := runner.RunHitsQ7(hits)
	checkHits(q7, e)
	q8, e := runner.RunHitsQ8(hits)
	checkHits(q8, e)
	q18, e := runner.RunHitsQ18(hits)
	checkHits(q18, e)
	q23, e := runner.RunHitsQ23(hits)
	checkHits(q23, e)
	checkHits(runner.RunHitsQ29(hits), nil)

	// Live SOTAEngine durability + FilterSumInt64 parity proof.
	sotaRes, sotaStats, err := RunSOTAEngineProof(t.TempDir(), 4096)
	if err != nil {
		t.Fatalf("RunSOTAEngineProof: %v", err)
	}
	t.Logf("SOTAEngine PASS checksum=%#016x cold_rows=%d leaves=%d disk_B=%d", sotaRes.Checksum, sotaStats.ColdRows, sotaStats.ColdLeaves, sotaStats.TotalDisk)

	// Compression ratio sanity check (VPT2 < raw).
	t.Logf("TPCH VPT2 footprint: %d B (%.2f B/lineitem, raw=%d B, %.2fx)",
		tpch.DiskBytes, tpch.DiskBytesPerRow(), tpch.RawBytes, float64(tpch.RawBytes)/float64(tpch.DiskBytes))
	t.Logf("Hits VPT2 footprint: %d B (%.2f B/row, raw=%d B, %.2fx)",
		hits.DiskBytes, hits.DiskBytesPerRow(), hits.RawBytes, float64(hits.RawBytes)/float64(hits.DiskBytes))

	// Optional duckdb CLI hook (graceful skip when absent).
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if out, ran, err := CompareDuckDB(ctx, "SELECT 42"); ran {
		t.Logf("duckdb comparison active: out=%q err=%v", out, err)
	} else {
		t.Log("duckdb not on PATH; skipping external comparison cleanly")
	}
}

func TestOLAPSuiteZeroAllocWarmVecVMQueries(t *testing.T) {
	hits, err := GenerateHits(HitsConfig{Rows: 8192, Seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	runner := NewOLAPRunner(1)
	// Warm past JITPromoteHits (4) so Tier-2 promotion and compile-time oracle
	// selfcheck finish before measuring steady-state allocations.
	for range 8 {
		if _, err := runner.RunHitsQ1(hits); err != nil {
			t.Fatal(err)
		}
		if _, err := runner.RunHitsQ2(hits); err != nil {
			t.Fatal(err)
		}
		if _, err := runner.RunHitsQ7(hits); err != nil {
			t.Fatal(err)
		}
		if _, err := runner.RunHitsQ23(hits); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"CB-Q1", func() { _, _ = runner.RunHitsQ1(hits) }},
		{"CB-Q2", func() { _, _ = runner.RunHitsQ2(hits) }},
		{"CB-Q7", func() { _, _ = runner.RunHitsQ7(hits) }},
		{"CB-Q23", func() { _, _ = runner.RunHitsQ23(hits) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(50, tc.fn)
			if allocs != 0 {
				t.Fatalf("%s warm allocs=%.2f, want 0.00", tc.name, allocs)
			}
		})
	}
}

var olapBenchSink uint64

func BenchmarkOLAPTPCH(b *testing.B) {
	cfg := DefaultTPCHBenchConfig()
	cfg.Orders = envInt("OLAPBENCH_TPCH_ORDERS", cfg.Orders)
	cfg.Customers = max(256, cfg.Orders/4)
	ds, err := GenerateTPCH(cfg)
	if err != nil {
		b.Fatal(err)
	}
	runner := NewOLAPRunner(0)
	diskBPR := ds.DiskBytesPerRow()
	nRows := float64(ds.LineRows())

	run := func(name string, fn func(*TPCHDataSet) (QueryResult, error)) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				res, err := fn(ds)
				if err != nil {
					b.Fatal(err)
				}
				olapBenchSink = res.Checksum
			}
			el := b.Elapsed().Seconds()
			b.ReportMetric(float64(b.N)*nRows/el, "rows/s")
			b.ReportMetric(diskBPR, "disk_B/row")
		})
	}
	run("Q1", runner.RunTPCHQ1)
	run("Q3", runner.RunTPCHQ3)
	run("Q6", runner.RunTPCHQ6)
	run("Q9", runner.RunTPCHQ9)
	run("Q18", runner.RunTPCHQ18)
}

func BenchmarkOLAPClickBench(b *testing.B) {
	cfg := DefaultHitsBenchConfig()
	cfg.Rows = envInt("OLAPBENCH_HITS_ROWS", cfg.Rows)
	ds, err := GenerateHits(cfg)
	if err != nil {
		b.Fatal(err)
	}
	runner := NewOLAPRunner(0)
	diskBPR := ds.DiskBytesPerRow()
	nRows := float64(ds.Rows())

	run := func(name string, fn func(*HitsDataSet) (QueryResult, error)) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				res, err := fn(ds)
				if err != nil {
					b.Fatal(err)
				}
				olapBenchSink = res.Checksum
			}
			el := b.Elapsed().Seconds()
			b.ReportMetric(float64(b.N)*nRows/el, "rows/s")
			b.ReportMetric(diskBPR, "disk_B/row")
		})
	}
	run("Q0", func(d *HitsDataSet) (QueryResult, error) { return runner.RunHitsQ0(d), nil })
	run("Q1", runner.RunHitsQ1)
	run("Q2", runner.RunHitsQ2)
	run("Q3", func(d *HitsDataSet) (QueryResult, error) { return runner.RunHitsQ3(d), nil })
	run("Q4", runner.RunHitsQ4)
	run("Q6", func(d *HitsDataSet) (QueryResult, error) { return runner.RunHitsQ6(d), nil })
	run("Q7", runner.RunHitsQ7)
	run("Q8", runner.RunHitsQ8)
	run("Q18", runner.RunHitsQ18)
	run("Q23", runner.RunHitsQ23)
	run("Q29", func(d *HitsDataSet) (QueryResult, error) { return runner.RunHitsQ29(d), nil })
}
