package query

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store/durable"
)

func openSOTATestDurableTable(tb testing.TB, rows int, groups int, seed int64, overflow bool) (*durable.Table, *durable.Snapshot) {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "sota.vdb")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = f.Close() })

	tbl, err := durable.Create(f, durable.Options{
		Durability:        durable.DurabilityBufferedVisible,
		MaxBatchDocuments: 512,
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })

	rng := rand.New(rand.NewSource(seed))
	const batchSize = 512
	var buf []byte
	for base := 0; base < rows; base += batchSize {
		end := min(base+batchSize, rows)
		err := tbl.Update(func(wb *durable.WriteBatch) error {
			for i := base; i < end; i++ {
				g := rng.Intn(groups)
				v := int64(rng.Intn(1_000_000) - 500_000)
				if overflow && i < 4 {
					v = math.MaxInt64 - int64(i)
				}
				key := fmt.Sprintf("r-%08d", i)
				buf = fmt.Appendf(buf[:0], `{"id":%d,"grp":%d,"val":%d}`, i, g, v)
				if err := wb.Put([]byte(key), buf); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			tb.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = snap.Close() })
	return tbl, snap
}

func runQueryToInts(tb testing.TB, exec *Exec, q *Query, snap *durable.Snapshot) [][]int64 {
	tb.Helper()
	exec.Options = ExecOptions{Workers: 1, BatchRows: 1024}
	if err := q.RunInto(exec, FromFile(snap)); err != nil {
		tb.Fatalf("RunInto failed: %v", err)
	}
	res := exec.Result
	rows := len(res.Columns[0].Cells)
	out := make([][]int64, rows)
	for r := range rows {
		row := make([]int64, len(res.Columns))
		for c := range res.Columns {
			v, ok := res.Columns[c].Cells[r].Int64()
			if !ok {
				tb.Fatalf("row %d col %d not int64: %+v", r, c, res.Columns[c].Cells[r])
			}
			row[c] = v
		}
		out[r] = row
	}
	return out
}

func runRefQueryToInts(tb testing.TB, q *Query, snap *durable.Snapshot) [][]int64 {
	tb.Helper()
	var refExec Exec
	defer refExec.Release()
	refExec.Options = ExecOptions{Workers: 2, BatchRows: 512}
	if err := q.RunInto(&refExec, FromFile(snap)); err != nil {
		tb.Fatalf("ref RunInto failed: %v", err)
	}
	res := refExec.Result
	rows := len(res.Columns[0].Cells)
	out := make([][]int64, rows)
	for r := range rows {
		row := make([]int64, len(res.Columns))
		for c := range res.Columns {
			v, ok := res.Columns[c].Cells[r].Int64()
			if !ok {
				tb.Fatalf("ref row %d col %d not int64: %+v", r, c, res.Columns[c].Cells[r])
			}
			row[c] = v
		}
		out[r] = row
	}
	return out
}

func TestFileExecuteSOTAParityAndOverflowFallback(t *testing.T) {
	_, snap := openSOTATestDurableTable(t, 4096, 32, 42, false)
	var exec Exec
	defer exec.Release()

	t.Run("order-by-desc-limit-20", func(t *testing.T) {
		q := Select(Path("id"), Path("val")).OrderBy("val", Desc).Limit(20)
		got := runQueryToInts(t, &exec, q, snap)
		if len(got) != 20 {
			t.Fatalf("got %d rows, want 20", len(got))
		}
		for i := 1; i < len(got); i++ {
			if got[i][1] > got[i-1][1] {
				t.Fatalf("not descending at %d: %d > %d", i, got[i][1], got[i-1][1])
			}
		}
		want := runRefQueryToInts(t, q, snap)
		for i := range want {
			if got[i][0] != want[i][0] || got[i][1] != want[i][1] {
				t.Fatalf("row %d mismatch: got=%v want=%v", i, got[i], want[i])
			}
		}
	})

	t.Run("order-by-asc-limit-20", func(t *testing.T) {
		q := Select(Path("id"), Path("val")).OrderBy("val", Asc).Limit(20)
		got := runQueryToInts(t, &exec, q, snap)
		want := runRefQueryToInts(t, q, snap)
		for i := range want {
			if got[i][0] != want[i][0] || got[i][1] != want[i][1] {
				t.Fatalf("row %d mismatch: got=%v want=%v", i, got[i], want[i])
			}
		}
	})

	t.Run("filter-and-order-by-desc-limit-20", func(t *testing.T) {
		q := Select(Path("id"), Path("val")).Where(Cmp("grp", Ge, int64(16))).OrderBy("val", Desc).Limit(20)
		got := runQueryToInts(t, &exec, q, snap)
		want := runRefQueryToInts(t, q, snap)
		if len(got) != len(want) {
			t.Fatalf("len got=%d want=%d", len(got), len(want))
		}
		for i := range want {
			if got[i][0] != want[i][0] || got[i][1] != want[i][1] {
				t.Fatalf("row %d mismatch: got=%v want=%v", i, got[i], want[i])
			}
		}
	})

	t.Run("filter-sum-all-ops", func(t *testing.T) {
		ops := []Op{Eq, Ne, Lt, Le, Gt, Ge}
		for _, op := range ops {
			q := Select(Count(), Sum("val")).Where(Cmp("grp", op, int64(16)))
			got := runQueryToInts(t, &exec, q, snap)
			want := runRefQueryToInts(t, q, snap)
			if got[0][0] != want[0][0] || got[0][1] != want[0][1] {
				t.Fatalf("op=%v mismatch: got=%v want=%v", op, got[0], want[0])
			}
		}
	})

	t.Run("group-by-dense-and-count", func(t *testing.T) {
		q := Select(Path("grp"), Count(), Sum("val")).GroupBy("grp").OrderBy("grp", Asc)
		got := runQueryToInts(t, &exec, q, snap)
		if len(got) != 32 {
			t.Fatalf("got %d groups, want 32", len(got))
		}
		want := runRefQueryToInts(t, q, snap)
		for r := range got {
			for c := range 3 {
				if got[r][c] != want[r][c] {
					t.Fatalf("row %d col %d got=%d want=%d", r, c, got[r][c], want[r][c])
				}
			}
		}
		qCnt := Select(Path("grp"), Count()).GroupBy("grp").OrderBy("grp", Desc)
		gotCnt := runQueryToInts(t, &exec, qCnt, snap)
		if len(gotCnt) != 32 || gotCnt[0][0] != 31 {
			t.Fatalf("count group unexpected: len=%d first=%v", len(gotCnt), gotCnt[0])
		}
	})

	t.Run("overflow-fails-closed-exact", func(t *testing.T) {
		_, ovSnap := openSOTATestDurableTable(t, 256, 4, 9, true)
		qSum := Select(Count(), Sum("val")).Where(Cmp("grp", Ge, int64(0)))
		var ovExec Exec
		defer ovExec.Release()
		ovExec.Options = ExecOptions{Workers: 1, BatchRows: 128}
		if err := qSum.RunInto(&ovExec, FromFile(ovSnap)); err != nil {
			t.Fatalf("overflow filter+sum failed: %v", err)
		}
		var refExec Exec
		defer refExec.Release()
		refExec.Options = ExecOptions{Workers: 2, BatchRows: 128}
		if err := qSum.RunInto(&refExec, FromFile(ovSnap)); err != nil {
			t.Fatalf("overflow ref failed: %v", err)
		}
		if ovExec.Result.Columns[1].Cells[0].String() != refExec.Result.Columns[1].Cells[0].String() {
			t.Fatalf("overflow sum mismatch: got=%s want=%s",
				ovExec.Result.Columns[1].Cells[0].String(), refExec.Result.Columns[1].Cells[0].String())
		}

		qGrp := Select(Path("grp"), Count(), Sum("val")).GroupBy("grp").OrderBy("grp", Asc)
		ovExec.Options = ExecOptions{Workers: 1, BatchRows: 128}
		if err := qGrp.RunInto(&ovExec, FromFile(ovSnap)); err != nil {
			t.Fatalf("overflow group by failed: %v", err)
		}
		refExec.Options = ExecOptions{Workers: 2, BatchRows: 128}
		if err := qGrp.RunInto(&refExec, FromFile(ovSnap)); err != nil {
			t.Fatalf("overflow group ref failed: %v", err)
		}
		for r := range len(refExec.Result.Columns[0].Cells) {
			g := ovExec.Result.Columns[2].Cells[r].String()
			w := refExec.Result.Columns[2].Cells[r].String()
			if g != w {
				t.Fatalf("overflow grp %d mismatch: got=%s want=%s", r, g, w)
			}
		}
	})
}

func TestFileExecuteSOTAZeroAllocsWarm(t *testing.T) {
	_, snap := openSOTATestDurableTable(t, 4096, 32, 42, false)
	var exec Exec
	defer exec.Release()
	var neverCancel CancelFlag

	check := func(name string, q *Query, opts ExecOptions) {
		t.Run(name, func(t *testing.T) {
			exec.Options = opts
			for range 3 {
				if err := q.RunInto(&exec, FromFile(snap)); err != nil {
					t.Fatal(err)
				}
			}
			allocs := alloctest.PerRun(50, func() {
				if err := q.RunInto(&exec, FromFile(snap)); err != nil {
					t.Fatal(err)
				}
			})
			if !isRaceDetector() && allocs != 0 {
				t.Fatalf("%s warm allocs=%v want=0", name, allocs)
			}
		})
	}

	check("order-by-desc-limit-20",
		Select(Path("id"), Path("val")).OrderBy("val", Desc).Limit(20),
		ExecOptions{Workers: 1, BatchRows: 1024})
	check("filter-sum-vecvm",
		Select(Count(), Sum("val")).Where(Cmp("grp", Ge, int64(16))),
		ExecOptions{Workers: 1, BatchRows: 1024, Cancel: &neverCancel})
	check("group-by-adaptive",
		Select(Path("grp"), Count(), Sum("val")).GroupBy("grp").OrderBy("grp", Asc),
		ExecOptions{Workers: 1, BatchRows: 1024})
}

func BenchmarkFileExecuteOrderByLimit20(b *testing.B) {
	_, snap := openSOTATestDurableTable(b, 50_000, 64, 101, false)
	q := Select(Path("id"), Path("val")).OrderBy("val", Desc).Limit(20)
	var exec Exec
	defer exec.Release()
	exec.Options = ExecOptions{Workers: 1, BatchRows: 1024}
	if err := q.RunInto(&exec, FromFile(snap)); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := q.RunInto(&exec, FromFile(snap)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFileExecuteFilterSumVecVM(b *testing.B) {
	_, snap := openSOTATestDurableTable(b, 50_000, 64, 101, false)
	q := Select(Count(), Sum("val")).Where(Cmp("grp", Ge, int64(32)))
	var exec Exec
	defer exec.Release()
	var neverCancel CancelFlag
	exec.Options = ExecOptions{Workers: 1, BatchRows: 1024, Cancel: &neverCancel}
	if err := q.RunInto(&exec, FromFile(snap)); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := q.RunInto(&exec, FromFile(snap)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFileExecuteFilterSum(b *testing.B) {
	_, snap := openSOTATestDurableTable(b, 50_000, 64, 101, false)
	q := Select(Count(), Sum("val")).Where(Cmp("grp", Ge, int64(32)))
	var exec Exec
	defer exec.Release()
	exec.Options = ExecOptions{Workers: 1, BatchRows: 1024}
	if err := q.RunInto(&exec, FromFile(snap)); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := q.RunInto(&exec, FromFile(snap)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFileExecuteGroupByDense(b *testing.B) {
	_, snap := openSOTATestDurableTable(b, 50_000, 64, 101, false)
	q := Select(Path("grp"), Count(), Sum("val")).GroupBy("grp").OrderBy("grp", Asc)
	var exec Exec
	defer exec.Release()
	exec.Options = ExecOptions{Workers: 1, BatchRows: 1024}
	if err := q.RunInto(&exec, FromFile(snap)); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := q.RunInto(&exec, FromFile(snap)); err != nil {
			b.Fatal(err)
		}
	}
}

func TestFileExecuteWaveF7LiveHooks(t *testing.T) {
	// 1. Live >32,768-row GROUP BY routes to HyperExec via q.RunInto!
	_, snap := openSOTATestDurableTable(t, 50_000, 64, 101, false)
	q := Select(Path("grp"), Count(), Sum("val")).GroupBy("grp").OrderBy("grp", Asc)
	exec := Exec{Options: ExecOptions{Workers: 1, BatchRows: 1024, AggregateBytes: 64 << 20}}
	defer exec.Release()
	if err := q.RunInto(&exec, FromFile(snap)); err != nil {
		t.Fatal(err)
	}
	if !exec.file.fastGroups.hyperMode {
		t.Fatal("expected live q.RunInto (>32,768 rows) to dispatch to HyperExec")
	}
}
