package query

import (
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestCountInt64KernelsMatchScalar(t *testing.T) {
	vals := []int64{
		math.MinInt64, math.MinInt64 + 1, -100, -1, 0, 1, 10, 42, 100,
		math.MaxInt64 - 1, math.MaxInt64, 0, 42, -1, 7, 8, 9, 10, 11,
		-50, 50, 25, 25, -25, 1000, -1000, 3, 4, 5, 6, 12, 13, 14, 15,
	}
	targets := []int64{math.MinInt64, -100, -1, 0, 1, 10, 42, 100, math.MaxInt64}
	ops := []Op{Eq, Ne, Lt, Le, Gt, Ge}
	for _, n := range []int{0, 1, 2, 7, 8, 9, 15, 16, 17, len(vals)} {
		slice := vals[:n]
		for _, target := range targets {
			for _, op := range ops {
				got := countInt64Order(slice, op, target)
				want := countInt64OrderScalar(slice, op, target)
				if got != want {
					t.Fatalf("order n=%d op=%v target=%d: got %d, want %d", n, op, target, got, want)
				}
			}
		}
		for _, bounds := range [][2]int64{
			{0, 0},
			{10, 5},
			{-10, 11},
			{math.MinInt64, math.MaxInt64},
			{math.MinInt64, math.MinInt64 + 1},
			{math.MaxInt64 - 1, math.MaxInt64},
			{10, 50},
		} {
			for _, unbounded := range []bool{false, true} {
				got := countInt64Interval(slice, bounds[0], bounds[1], unbounded)
				want := countInt64IntervalScalar(slice, bounds[0], bounds[1], unbounded)
				if got != want {
					t.Fatalf("interval n=%d [%d,%d) unbounded=%v: got %d, want %d",
						n, bounds[0], bounds[1], unbounded, got, want)
				}
			}
		}
	}
}

func runViaBatchedColumns(t testing.TB, e *Exec, snap *durable.Snapshot, q *Query) {
	t.Helper()
	p, err := q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	n, err := normalizeFileOptions(e.Options)
	if err != nil {
		t.Fatal(err)
	}
	rr, rb, err := normalizeResultBudget(e.Options)
	if err != nil {
		t.Fatal(err)
	}
	ab, err := normalizeAggregateBytes(e.Options)
	if err != nil {
		t.Fatal(err)
	}
	e.Result.RowCount = 0
	e.Result.fileData.reset()
	e.Result.beginResultBudget(rr, rb)
	e.Workspace.aggregateBudget.begin(ab)
	e.Workspace.heapWorkBudget.disable()
	e.Stats = ExecStats{}
	st := ExecStats{Workers: n.workers, RowsTotal: snap.Len()}
	res, st2, err := p.runFileSnapshotBatched(e, snap, nil, nil, n, st)
	if err != nil {
		t.Fatal(err)
	}
	e.Result, e.Stats = res, st2
}

func TestColumnFastFiltersParityAndZeroAllocs(t *testing.T) {
	const rows = filePackedCountBenchRows
	snap := filePackedCountSnapshot(t, rows)
	queries := []struct {
		name string
		q    *Query
	}{
		{"eq_label", Select(Count()).Where(Cmp("label", Eq, "dict-3"))},
		{"eq_n", Select(Count()).Where(Cmp("n", Eq, 313))},
		{"order_lt", Select(Count()).Where(Cmp("n", Lt, 512))},
		{"order_le", Select(Count()).Where(Cmp("n", Le, 512))},
		{"order_gt", Select(Count()).Where(Cmp("n", Gt, 512))},
		{"order_ge", Select(Count()).Where(Cmp("n", Ge, 512))},
		{"interval_half", Select(Count()).Where(And(Cmp("n", Ge, 256), Cmp("n", Lt, 768)))},
		{"interval_empty", Select(Count()).Where(And(Cmp("n", Ge, 768), Cmp("n", Lt, 256)))},
		{"extrema_min", Select(Min("n"))},
		{"extrema_max", Select(Max("n"))},
		{"extrema_min_max", Select(Min("n"), Max("n"))},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			var want Exec
			wantRun := func() {
				if err := tc.q.RunInto(&want, FromFile(snap)); err != nil {
					t.Fatal(err)
				}
			}
			wantRun()
			wantRun()
			defer want.Release()
			if allocs := alloctest.PerRun(50, wantRun); allocs != 0 {
				t.Fatalf("%s packed expected 0 warm allocs, got %.2f", tc.name, allocs)
			}
			got := Exec{Options: ExecOptions{Workers: 1}}
			defer got.Release()
			run := func() { runViaBatchedColumns(t, &got, snap, tc.q) }
			run()
			run()
			if resultKey(got.Result) != resultKey(want.Result) {
				t.Fatalf("%s mismatch: got=%s want=%s", tc.name, resultKey(got.Result), resultKey(want.Result))
			}
			if allocs := alloctest.PerRun(50, run); allocs != 0 {
				t.Fatalf("%s unpacked expected 0 warm allocs, got %.2f", tc.name, allocs)
			}
		})
	}
}

func TestColumnFastFiltersMixedAndCancel(t *testing.T) {
	snap, heap := filePackedIntegerExtremaSnapshot(t, 1024,
		durable.Options{Table: store.Options{ChunkDocuments: 64}},
		func(row int) []byte {
			switch {
			case row%17 == 0:
				return fmt.Appendf(nil, `{"id":%d}`, row)
			case row%19 == 0:
				return fmt.Appendf(nil, `{"id":%d,"k":null,"s":null}`, row)
			case row%23 == 0:
				return fmt.Appendf(nil, `{"id":%d,"k":%d.0,"s":"esc\"%d"}`, row, row%11, row%3)
			default:
				return fmt.Appendf(nil, `{"id":%d,"k":%d,"s":"lbl-%d"}`, row, row%11, row%5)
			}
		},
	)
	queries := []*Query{
		Select(Count()).Where(Cmp("s", Eq, "lbl-2")),
		Select(Count()).Where(Cmp("s", Eq, `esc"1`)),
		Select(Count()).Where(Cmp("k", Eq, 3)),
		Select(Count()).Where(Cmp("k", Lt, 5)),
		Select(Count()).Where(And(Cmp("k", Ge, 2), Cmp("k", Lt, 7))),
		Select(Min("k"), Max("k")),
	}
	var flag CancelFlag
	for i, q := range queries {
		var want Exec
		if err := q.RunInto(&want, FromSnapshot(heap)); err != nil {
			t.Fatal(err)
		}
		got := Exec{Options: ExecOptions{Workers: 1, Cancel: &flag}}
		runViaBatchedColumns(t, &got, snap, q)
		if resultKey(got.Result) != resultKey(want.Result) {
			t.Fatalf("query %d mismatch: got=%s want=%s", i, resultKey(got.Result), resultKey(want.Result))
		}
		got.Release()
		want.Release()
	}
}

func BenchmarkColumnsVsCover(b *testing.B) {
	const rows = filePackedCountBenchRows
	snap := filePackedCountSnapshot(b, rows)
	cases := []struct {
		name string
		q    *Query
	}{
		{"eq_label_dict7", Select(Count()).Where(Cmp("label", Eq, "dict-3"))},
		{"eq_n_for10", Select(Count()).Where(Cmp("n", Eq, 313))},
		{"order_half_lt", Select(Count()).Where(Cmp("n", Lt, 512))},
		{"interval_half", Select(Count()).Where(And(Cmp("n", Ge, 256), Cmp("n", Lt, 768)))},
		{"extrema_min_max", Select(Min("n"), Max("n"))},
	}
	for _, tc := range cases {
		b.Run(tc.name+"/cover", func(b *testing.B) {
			e := Exec{Options: ExecOptions{Workers: 1}}
			defer e.Release()
			src := FromFile(snap)
			if err := tc.q.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := tc.q.RunInto(&e, src); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/columns", func(b *testing.B) {
			e := Exec{Options: ExecOptions{Workers: 1}}
			defer e.Release()
			runViaBatchedColumns(b, &e, snap, tc.q)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				runViaBatchedColumns(b, &e, snap, tc.q)
			}
		})
	}
}
