package query

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildCBOCrossoverTable(tb testing.TB, rows int, withNulls bool) (*durable.Table, *durable.Snapshot, *FileBSIBundle) {
	tb.Helper()
	f, err := os.Create(filepath.Join(tb.TempDir(), "cbo.vjc"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })

	countries := []string{"BR", "DE", "FR", "GB", "JP", "US"}
	statuses := []string{"ok", "ok_fast", "warn", "err"}
	rng := rand.New(rand.NewPCG(77, 88))
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := at; i < end; i++ {
				var doc []byte
				amt := 10 + rng.IntN(1000)
				score := rng.IntN(100_000)
				cc := countries[i%len(countries)]
				st := statuses[i%len(statuses)]
				if withNulls && i%17 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"amount":%d,"score":%d,"status":%q}`, i, amt, score, st)
				} else if withNulls && i%23 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"amount":null,"score":null,"country":null,"status":%q}`, i, st)
				} else {
					doc = fmt.Appendf(nil, `{"id":%d,"amount":%d,"score":%d,"country":%q,"status":%q}`, i, amt, score, cc, st)
				}
				if err := b.Put(fmt.Appendf(nil, "k%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = snap.Close() })
	bundle, err := BuildFileBSIBundle(snap, []string{"/amount", "/score"}, []string{"/country", "/status"}, 4096)
	if err != nil {
		tb.Fatal(err)
	}
	return tbl, snap, bundle
}

func evaluateCostDecisionForTest(t *testing.T, snap *durable.Snapshot, bundle *FileBSIBundle, q *Query) (bool, bsiCostReason, func() (bool, bsiCostReason)) {
	t.Helper()
	p, err := q.compile()
	if err != nil {
		t.Fatal(err)
	}
	sc := &fileBSIScratch{}
	if !p.compileBSIWhere(bundle, sc) {
		t.Fatalf("compileBSIWhere declined query")
	}
	stats := ExecStats{RowsTotal: snap.Len()}
	var shape bsiQueryShape
	var targetInt *storeio.BSIView
	var groupDict *storeio.DictBSIView
	switch {
	case p.singleRow && !p.grouped:
		shape = bsiShapeScalarAgg
		for _, col := range p.columns {
			if col.agg == aggSum || col.agg == aggMin || col.agg == aggMax {
				if iv, ok := bundle.Int.Column(p.numPaths[col.num].indexPath()); ok {
					targetInt = iv
					break
				}
			}
		}
	case p.grouped && len(p.groupCols) == 1:
		shape = bsiShapeGroupBy
		dv, ok := bundle.Dict.Column(p.valuePaths[p.groupCols[0]].indexPath())
		if !ok {
			t.Fatalf("missing group dict column")
		}
		groupDict = dv
		for _, col := range p.columns {
			if col.agg == aggSum {
				if iv, ok := bundle.Int.Column(p.numPaths[col.num].indexPath()); ok {
					targetInt = iv
					break
				}
			}
		}
	default:
		shape = bsiShapeTopK
		iv, ok := bundle.Int.Column(p.valuePaths[p.order[0].value].indexPath())
		if !ok {
			t.Fatalf("missing order int column")
		}
		targetInt = iv
	}
	eval := func() (bool, bsiCostReason) {
		return shouldUseFileBSI(sc, stats, shape, targetInt, groupDict)
	}
	use, reason := eval()
	return use, reason, eval
}

func TestCBOBSILaneSelectionAndParity(t *testing.T) {
	qCountSum := Select(Count(), Sum("amount")).Where(And(Cmp("country", Eq, "US"), Cmp("amount", Ge, 500)))
	qGroupBy := Select(Path("country"), Count(), Sum("amount")).GroupBy("country").OrderBy("country", Asc)
	qTopK := Select(Path("score")).OrderBy("score", DescNullsLast).Limit(10)

	cases := []struct {
		name      string
		rows      int
		withNulls bool
		q         *Query
		wantUse   bool
		wantRsn   bsiCostReason
	}{
		{"ZeroNull_8k_CountSum", 8192, false, qCountSum, false, bsiCostDeclineSmallEliasFano},
		{"ZeroNull_8k_GroupBy", 8192, false, qGroupBy, false, bsiCostDeclineSmallEliasFano},
		{"ZeroNull_8k_TopK", 8192, false, qTopK, false, bsiCostDeclineSmallEliasFano},
		{"Nullable_8k_CountSum", 8192, true, qCountSum, true, bsiCostAllowNullableScalarAgg},
		{"Nullable_8k_GroupBy", 8192, true, qGroupBy, false, bsiCostDeclineSmallEliasFano},
		{"Nullable_8k_TopK", 8192, true, qTopK, false, bsiCostDeclineSmallEliasFano},
		{"ZeroNull_12k_CountSum", 12288, false, qCountSum, true, bsiCostAllowBitmap},
		{"ZeroNull_12k_GroupBy", 12288, false, qGroupBy, true, bsiCostAllowBitmap},
		{"ZeroNull_12k_TopK", 12288, false, qTopK, true, bsiCostAllowBitmap},
		{"Nullable_32k_CountSum", 32768, true, qCountSum, true, bsiCostAllowNullableScalarAgg},
		{"Nullable_32k_GroupBy", 32768, true, qGroupBy, true, bsiCostAllowBitmap},
		{"Nullable_32k_TopK", 32768, true, qTopK, true, bsiCostAllowBitmap},
	}

	type tableKey struct {
		rows      int
		withNulls bool
	}
	type tableVal struct {
		snap   *durable.Snapshot
		bundle *FileBSIBundle
	}
	cache := make(map[tableKey]tableVal)
	getTbl := func(rows int, withNulls bool) tableVal {
		k := tableKey{rows, withNulls}
		if v, ok := cache[k]; ok {
			return v
		}
		_, snap, bundle := buildCBOCrossoverTable(t, rows, withNulls)
		t.Cleanup(func() { DetachFileBSI(bundle.Identity().StoreID) })
		v := tableVal{snap, bundle}
		cache[k] = v
		return v
	}

	var eBase, eGated Exec
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tv := getTbl(tc.rows, tc.withNulls)
			storeID := tv.bundle.Identity().StoreID
			use, rsn, eval := evaluateCostDecisionForTest(t, tv.snap, tv.bundle, tc.q)
			if use != tc.wantUse || rsn != tc.wantRsn {
				t.Fatalf("got (use=%v, reason=%d), want (use=%v, reason=%d)", use, rsn, tc.wantUse, tc.wantRsn)
			}
			// Zero-alloc gate on cost estimator itself.
			if a := testing.AllocsPerRun(100, func() { _, _ = eval() }); a != 0 {
				t.Fatalf("cost estimator allocated %.2f allocs/run, want 0", a)
			}
			// Parity check against forced fallback.
			src := FromFile(tv.snap)
			DetachFileBSI(storeID)
			if err := tc.q.RunInto(&eBase, src); err != nil {
				t.Fatalf("fallback: %v", err)
			}
			AttachFileBSI(tv.bundle)
			if err := tc.q.RunInto(&eGated, src); err != nil {
				t.Fatalf("gated: %v", err)
			}
			assertBSIResultsEqual(t, tc.name, &eGated.Result, &eBase.Result)
		})
	}

	// Pure-FD VCC1 shortcut must stay on BSI even on an 8,192-row zero-NULL table.
	t.Run("VCC1_PureFD_8k", func(t *testing.T) {
		_, snap, sb := buildFileBSIVCC1TestTable(t, 8192)
		bundle := FileBSIBundleFromSidecar(sb)
		defer DetachFileBSI(bundle.Identity().StoreID)
		qPure := Select(Count(), Sum("price")).Where(And(Cmp("service", Eq, "core"), Cmp("price", Ge, 1000), Cmp("price", Le, 50000)))
		use, rsn, eval := evaluateCostDecisionForTest(t, snap, bundle, qPure)
		if !use || rsn != bsiCostAllowVCCFD {
			t.Fatalf("VCC1 pure FD got (use=%v, reason=%d), want (true, %d)", use, rsn, bsiCostAllowVCCFD)
		}
		if a := testing.AllocsPerRun(100, func() { _, _ = eval() }); a != 0 {
			t.Fatalf("VCC1 cost estimator allocated %.2f allocs/run, want 0", a)
		}
	})
}

func BenchmarkCBOBSILaneCrossover(b *testing.B) {
	sizes := []int{8192, 32768}
	shapes := []struct {
		name string
		q    *Query
	}{
		{"CountSumCompound", Select(Count(), Sum("amount")).Where(And(Cmp("country", Eq, "US"), Cmp("amount", Ge, 500)))},
		{"GroupByCountry", Select(Path("country"), Count(), Sum("amount")).GroupBy("country").OrderBy("country", Asc)},
		{"TopK10Score", Select(Path("score")).OrderBy("score", DescNullsLast).Limit(10)},
	}
	for _, withNulls := range []bool{false, true} {
		label := "ZeroNull"
		if withNulls {
			label = "Nullable"
		}
		for _, n := range sizes {
			_, snap, bundle := buildCBOCrossoverTable(b, n, withNulls)
			storeID := bundle.Identity().StoreID
			src := FromFile(snap)
			var e Exec
			for _, sh := range shapes {
				b.Run(fmt.Sprintf("%s_%d/%s/Gated", label, n, sh.name), func(b *testing.B) {
					AttachFileBSI(bundle)
					defer DetachFileBSI(storeID)
					if err := sh.q.RunInto(&e, src); err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					for b.Loop() {
						if err := sh.q.RunInto(&e, src); err != nil {
							b.Fatal(err)
						}
					}
				})
				b.Run(fmt.Sprintf("%s_%d/%s/NoBSI", label, n, sh.name), func(b *testing.B) {
					DetachFileBSI(storeID)
					if err := sh.q.RunInto(&e, src); err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					for b.Loop() {
						if err := sh.q.RunInto(&e, src); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}
