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

	// 2. CDE RLE / Dict / FOR live hooks + 0.00 allocs/run warm.
	vals := make([]int64, 4096)
	var wantSum int64
	for i := range vals {
		vals[i] = int64(i / 64)
		wantSum += vals[i]
	}
	var rle CDERLEInt64
	if err := EncodeCDERLEInt64Into(&rle, vals, nil); err != nil {
		t.Fatal(err)
	}
	agg, err := ExecFileCDERLEAgg(&rle)
	if err != nil || agg.Count != 4096 || agg.Sum.Hi != 0 || int64(agg.Sum.Lo) != wantSum {
		t.Fatalf("CDE RLE hook mismatch: agg=%+v wantSum=%d err=%v", agg, wantSum, err)
	}
	if a := alloctest.PerRun(50, func() { _, _ = ExecFileCDERLEAgg(&rle) }); a != 0 {
		t.Fatalf("ExecFileCDERLEAgg allocs = %.2f, want 0.00", a)
	}

	dictRows := make([][]byte, 2048)
	for i := range dictRows {
		if i%4 == 0 {
			dictRows[i] = []byte("us-east")
		} else {
			dictRows[i] = []byte("eu-west")
		}
	}
	var dict CDEDictColumn
	if err := EncodeCDEDictColumnInto(&dict, dictRows, nil); err != nil {
		t.Fatal(err)
	}
	var dSc CDEDictFilterScratch
	cnt, err := ExecFileCDEDictFilterEq(&dict, []byte("us-east"), &dSc)
	if err != nil || cnt != 512 {
		t.Fatalf("CDE Dict hook mismatch: cnt=%d want=512 err=%v", cnt, err)
	}
	if a := alloctest.PerRun(50, func() { _, _ = ExecFileCDEDictFilterEq(&dict, []byte("us-east"), &dSc) }); a != 0 {
		t.Fatalf("ExecFileCDEDictFilterEq allocs = %.2f, want 0.00", a)
	}

	var forCol CDEFORColumn
	if err := EncodeCDEFORColumnInto(&forCol, vals, nil); err != nil {
		t.Fatal(err)
	}
	fSum, fCnt, err := ExecFileCDEFORSum(&forCol)
	if err != nil || fCnt != 4096 || int64(fSum.Lo) != wantSum {
		t.Fatalf("CDE FOR hook mismatch: sum=%+v cnt=%d want=%d err=%v", fSum, fCnt, wantSum, err)
	}
	if a := alloctest.PerRun(50, func() { _, _, _ = ExecFileCDEFORSum(&forCol) }); a != 0 {
		t.Fatalf("ExecFileCDEFORSum allocs = %.2f, want 0.00", a)
	}

	// 3. FSE1 star-join aggregate pushdown live hook + 0.00 allocs/run warm.
	relA := FSERelation{Keys: []int64{1, 2, 2}}
	relB := FSERelation{Keys: []int64{1, 1, 2}, Vals: []int64{10, 20, 30}}
	relC := FSERelation{Keys: []int64{1, 2}, Vals: []int64{1, 2}}
	var fseSc FSEScratch
	fseRes, err := ExecFileFSEStarJoinAgg(&relA, &relB, &relC, &fseSc)
	if err != nil {
		t.Fatal(err)
	}
	// Join pairs:
	//   key=1 (mult 1): (10,1), (20,1) -> rowCount=2, sumB=30, sumC=2, bilinear=30
	//   key=2 (mult 2): (30,2) x2      -> rowCount=2, sumB=60, sumC=4, bilinear=120
	if !fseRes.RowCount.Equal(FSEInt256FromU64(4)) ||
		!fseRes.AggB.Sum.Equal(FSEInt256FromI64(90)) ||
		!fseRes.AggC.Sum.Equal(FSEInt256FromI64(6)) ||
		!fseRes.BilinearSum.Equal(FSEInt256FromI64(150)) {
		t.Fatalf("FSE1 star join hook mismatch: %+v", fseRes)
	}
	if a := alloctest.PerRun(50, func() { _, _ = ExecFileFSEStarJoinAgg(&relA, &relB, &relC, &fseSc) }); a != 0 {
		t.Fatalf("ExecFileFSEStarJoinAgg allocs = %.2f, want 0.00", a)
	}

	// 4. UniversalVecVM + UniversalGroupBy live hooks + 0.00 allocs/run warm.
	var batch UVecBatch
	batch.Rows = 64
	batch.Cols = make([]UVecReg, 2)
	batch.Cols[0].Kind = UVecTypeInt64
	batch.Cols[1].Kind = UVecTypeString
	for i := range batch.Rows {
		batch.Cols[0].I64[i] = int64(i)
		if i%2 == 0 {
			batch.Cols[1].Str[i] = MakeVecStringView("HTTPS://VIBEDB.DEV/x", &batch.StrArena)
		} else {
			batch.Cols[1].Str[i] = MakeVecStringView("http://other.org/y", &batch.StrArena)
		}
	}
	var prog UVecProgram
	prog.NumRegs = 4
	likeID := prog.AddLike("https://%")
	prog.Instrs = []UVecInstr{
		{Op: UVecOpLoadCol, Dst: 0, A: 0},
		{Op: UVecOpLoadCol, Dst: 1, A: 1},
		{Op: UVecOpLowerASCII, Dst: 2, A: 1},
		{Op: UVecOpLike, Dst: 3, A: 2, ImmLitID: likeID},
	}
	var vm UniversalVecVM
	var sel []uint16
	sel, err = ExecFileUniversalVecVM(&vm, &prog, &batch, 3, sel)
	if err != nil || len(sel) != 32 {
		t.Fatalf("UniversalVecVM hook mismatch: len(sel)=%d want=32 err=%v", len(sel), err)
	}
	gb := NewUniversalGroupBy(64, false)
	keyRegs := []UVecReg{vm.Regs[2]}
	ExecFileUniversalGroupBy(gb, keyRegs, &vm.Regs[0], batch.Rows, sel, vm.OutArena)
	if gb.Len() != 1 {
		t.Fatalf("UniversalGroupBy hook len=%d, want 1", gb.Len())
	}
	if a := alloctest.PerRun(50, func() {
		sel, _ = ExecFileUniversalVecVM(&vm, &prog, &batch, 3, sel)
		gb.Reset(64)
		ExecFileUniversalGroupBy(gb, keyRegs, &vm.Regs[0], batch.Rows, sel, vm.OutArena)
	}); a != 0 {
		t.Fatalf("ExecFileUniversalVecVM+GroupBy allocs = %.2f, want 0.00", a)
	}
}

func BenchmarkFileExecuteWaveF7Hooks(b *testing.B) {
	vals := make([]int64, 65_536)
	for i := range vals {
		vals[i] = int64(i / 64)
	}
	var rle CDERLEInt64
	_ = EncodeCDERLEInt64Into(&rle, vals, nil)
	b.Run("CDE_RLE_SumCountMinMax_64k", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := ExecFileCDERLEAgg(&rle); err != nil {
				b.Fatal(err)
			}
		}
	})

	var forCol CDEFORColumn
	_ = EncodeCDEFORColumnInto(&forCol, vals, nil)
	b.Run("CDE_FOR_Sum_64k", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, _, err := ExecFileCDEFORSum(&forCol); err != nil {
				b.Fatal(err)
			}
		}
	})

	aKeys := make([]int64, 10_000)
	aVals := make([]int64, 10_000)
	bKeys := make([]int64, 20_000)
	cKeys := make([]int64, 10_000)
	cVals := make([]int64, 10_000)
	for i := range 10_000 {
		aKeys[i] = int64(i % 100)
		aVals[i] = int64(i)
		cKeys[i] = int64(i % 100)
		cVals[i] = int64(i + 1)
	}
	for i := range 20_000 {
		bKeys[i] = int64(i % 100)
	}
	relA := FSERelation{Keys: bKeys}
	relB := FSERelation{Keys: aKeys, Vals: aVals}
	relC := FSERelation{Keys: cKeys, Vals: cVals}
	var fseSc FSEScratch
	_, _ = ExecFileFSEStarJoinAgg(&relA, &relB, &relC, &fseSc)
	b.Run("FSE1_StarJoin_10k_20k_10k", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := ExecFileFSEStarJoinAgg(&relA, &relB, &relC, &fseSc); err != nil {
				b.Fatal(err)
			}
		}
	})
}
