package query

import (
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func makeJoinTwoColSnap(t *testing.T, name string, keys []string, present []bool) (*durable.Snapshot, func()) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name+".vjc")
	spec := []columnbatch.ColSpec{
		{Name: "k", Type: columnbatch.TypeBytes},
		{Name: "v", Type: columnbatch.TypeInt64},
	}
	tbl, f := openExecTestTable(t, path, spec)
	if len(keys) > 0 {
		var wb columnbatch.WideBatch
		wb.ResetSchema(spec...)
		nw := columnbatch.NullWords(len(keys))
		wb.Cols[0].Nulls = make([]uint64, nw)
		wb.Cols[0].Refs = make([]uint64, len(keys))
		wb.Cols[1].Nulls = make([]uint64, nw)
		wb.Cols[1].I64 = make([]int64, len(keys))
		rowKeys := make([][]byte, len(keys))
		for i, k := range keys {
			rk := make([]byte, 8)
			binary.BigEndian.PutUint64(rk, uint64(i+1))
			rowKeys[i] = rk
			off := len(wb.Cols[0].Arena)
			wb.Cols[0].Arena = append(wb.Cols[0].Arena, k...)
			wb.Cols[0].Refs[i] = columnbatch.PackRef(off, len(k))
			if present[i] {
				wb.Cols[1].I64[i] = int64(i + 1)
			} else {
				wb.Cols[1].SetNull(i)
			}
		}
		wb.Cols[0].Rows = len(keys)
		wb.Cols[1].Rows = len(keys)
		wb.Rows = len(keys)
		if err := tbl.PutColumnarWideBatch(rowKeys, &wb, nil, nil); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatalf("put %s: %v", name, err)
		}
	}
	snap := new(durable.Snapshot)
	if err := tbl.SnapshotInto(snap); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatalf("snapshot %s: %v", name, err)
	}
	return snap, func() {
		snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

func TestCompressedDictEquiJoinFreqCountZeroPairs(t *testing.T) {
	t.Run("hot_key_4096x4096_zero_pairs", func(t *testing.T) {
		const n = 4096
		hot := repeatStrings([]string{"hot"}, n)
		dimSnap, closeDim := makeJoinOracleSnap(t, "dim_hot", hot)
		defer closeDim()
		factSnap, closeFact := makeJoinOracleSnap(t, "fact_hot", hot)
		defer closeFact()

		var exec Exec
		cur, handled, err := CompressedDictEquiJoinInto(&exec, CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    0,
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		})
		if err != nil || !handled || !cur.Next() {
			t.Fatalf("CompressedDictEquiJoinInto: handled=%v err=%v", handled, err)
		}
		got, _ := exec.Result.Columns[0].Cells[0].Int64()
		want := int64(n) * int64(n)
		if got != want {
			t.Fatalf("hot key COUNT(*) got=%d want=%d", got, want)
		}
		if exec.Stats.JoinPairs != 0 {
			t.Fatalf("expected ZERO emitted pairs on eligible COUNT(*), got %d", exec.Stats.JoinPairs)
		}
		if exec.ColumnarCompressedStats().JoinFreqFastPath == 0 {
			t.Fatalf("expected JoinFreqFastPath > 0, got %+v", exec.ColumnarCompressedStats())
		}
	})

	t.Run("multi_stripe_skew_null_perm_codes_and_workers", func(t *testing.T) {
		d0 := repeatStrings([]string{"a", "b", "c", joinOracleNull, "a", "a"}, 16)
		d1 := repeatStrings([]string{"c", "d", "a", joinOracleNull, "b", "c"}, 16)
		f0 := repeatStrings([]string{"b", "x", "a", joinOracleNull, "c"}, 16)
		f1 := repeatStrings([]string{"d", "d", "a", "y", joinOracleNull}, 16)
		want := oracleJoinCount([][]string{d0, d1}, [][]string{f0, f1}, columnbatch.JoinInner, false)

		ds0, c0 := makeJoinOracleSnap(t, "fd0", d0)
		defer c0()
		ds1, c1 := makeJoinOracleSnap(t, "fd1", d1)
		defer c1()
		fs0, cf0 := makeJoinOracleSnap(t, "ff0", f0)
		defer cf0()
		fs1, cf1 := makeJoinOracleSnap(t, "ff1", f1)
		defer cf1()

		for _, workers := range []int{1, 2} {
			var exec Exec
			cur, handled, err := CompressedDictEquiJoinInto(&exec, CompressedJoinSpec{
				FactSnaps: []*durable.Snapshot{fs0, fs1},
				FactCol:   0,
				DimSnaps:  []*durable.Snapshot{ds0, ds1},
				DimCol:    0,
				Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
				Workers:   workers,
			})
			if err != nil || !handled || !cur.Next() {
				t.Fatalf("workers=%d: handled=%v err=%v", workers, handled, err)
			}
			got, _ := exec.Result.Columns[0].Cells[0].Int64()
			if uint64(got) != want {
				t.Fatalf("workers=%d got=%d want=%d", workers, got, want)
			}
			if exec.Stats.JoinPairs != 0 || exec.ColumnarCompressedStats().JoinFreqFastPath != 2 {
				t.Fatalf("workers=%d expected 0 pairs & 2 freq stripes, got stats=%+v cstats=%+v",
					workers, exec.Stats, exec.ColumnarCompressedStats())
			}
		}
	})

	t.Run("dim_and_fact_predicates_and_all_missed", func(t *testing.T) {
		dimVals := repeatStrings([]string{"alpha", "beta", "gamma", "alpha"}, 16)
		factVals := repeatStrings([]string{"beta", "gamma", "delta", "alpha"}, 16)
		ds, cd := makeJoinOracleSnap(t, "fpd", dimVals)
		defer cd()
		fs, cf := makeJoinOracleSnap(t, "fpf", factVals)
		defer cf()

		var exec Exec
		cur, handled, err := CompressedDictEquiJoinInto(&exec, CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{fs},
			FactCol:   0,
			FactPreds: []CompressedPredicate{{Kind: PredBytesEq, Col: 0, BytesVal: []byte("alpha")}},
			DimSnaps:  []*durable.Snapshot{ds},
			DimCol:    0,
			DimPreds:  []CompressedPredicate{{Kind: PredBytesEq, Col: 0, BytesVal: []byte("alpha")}},
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		})
		if err != nil || !handled || !cur.Next() {
			t.Fatalf("filtered freq join: handled=%v err=%v", handled, err)
		}
		got, _ := exec.Result.Columns[0].Cells[0].Int64()
		want := int64(32 * 16) // alpha appears 32x in dim, 16x in fact
		if got != want {
			t.Fatalf("filtered got=%d want=%d", got, want)
		}
		if exec.Stats.JoinPairs != 0 {
			t.Fatalf("expected 0 pairs, got %d", exec.Stats.JoinPairs)
		}

		// Disjoint predicate -> 0.
		cur2, handled2, err2 := CompressedDictEquiJoinInto(&exec, CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{fs},
			FactCol:   0,
			FactPreds: []CompressedPredicate{{Kind: PredBytesEq, Col: 0, BytesVal: []byte("gamma")}},
			DimSnaps:  []*durable.Snapshot{ds},
			DimCol:    0,
			DimPreds:  []CompressedPredicate{{Kind: PredBytesEq, Col: 0, BytesVal: []byte("alpha")}},
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		})
		if err2 != nil || !handled2 || !cur2.Next() {
			t.Fatalf("disjoint freq join: handled=%v err=%v", handled2, err2)
		}
		got2, _ := exec.Result.Columns[0].Cells[0].Int64()
		if got2 != 0 {
			t.Fatalf("disjoint got=%d want 0", got2)
		}
	})

	t.Run("distinct_key_budget_fallback_exact", func(t *testing.T) {
		dimVals := repeatStrings([]string{"k1", "k2", "k3", "k4"}, 16)
		factVals := repeatStrings([]string{"k1", "k3"}, 16)
		ds, cd := makeJoinOracleSnap(t, "fb_d", dimVals)
		defer cd()
		fs, cf := makeJoinOracleSnap(t, "fb_f", factVals)
		defer cf()

		var exec Exec
		sc := exec.file.ensureColumnar()
		sc.cSc.join.freq.maxKeys = 2
		defer func() { sc.cSc.join.freq.maxKeys = 0 }()

		cur, handled, err := CompressedDictEquiJoinInto(&exec, CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{fs},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{ds},
			DimCol:    0,
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		})
		if err != nil || !handled || !cur.Next() {
			t.Fatalf("budget fallback: handled=%v err=%v", handled, err)
		}
		got, _ := exec.Result.Columns[0].Cells[0].Int64()
		want := int64(16*16 + 16*16)
		if got != want {
			t.Fatalf("budget fallback got=%d want=%d", got, want)
		}
		if exec.ColumnarCompressedStats().JoinFreqFastPath != 0 {
			t.Fatalf("expected freq fast path disabled when over key budget, got %+v", exec.ColumnarCompressedStats())
		}
		if exec.Stats.JoinPairs != uint64(want) {
			t.Fatalf("expected pair fallback to emit %d pairs, got %d", want, exec.Stats.JoinPairs)
		}
	})

	t.Run("freq_table_overflow_guard", func(t *testing.T) {
		var ft joinFreqTable
		if !ft.addI64(1, 1, 1<<62) {
			t.Fatal("initial add should succeed")
		}
		if ft.addI64(1, 1, 1<<62) {
			t.Fatal("expected int64 overflow rejection")
		}
	})

	t.Run("grouped_on_join_key_count_star_zero_pairs", func(t *testing.T) {
		d0 := repeatStrings([]string{"a", "b", "c", joinOracleNull, "a", "a"}, 12)
		d1 := repeatStrings([]string{"c", "d", "a", joinOracleNull, "b", "c"}, 10)
		f0 := repeatStrings([]string{"b", "x", "a", joinOracleNull, "c"}, 14)
		f1 := repeatStrings([]string{"d", "d", "a", "y", joinOracleNull}, 8)

		want := make(map[string]int64)
		dc := make(map[string]int64)
		for _, s := range [][]string{d0, d1} {
			for _, v := range s {
				if v != joinOracleNull {
					dc[v]++
				}
			}
		}
		for _, s := range [][]string{f0, f1} {
			for _, v := range s {
				if v != joinOracleNull && dc[v] > 0 {
					want[v] += dc[v]
				}
			}
		}

		ds0, c0 := makeJoinOracleSnap(t, "gd0", d0)
		defer c0()
		ds1, c1 := makeJoinOracleSnap(t, "gd1", d1)
		defer c1()
		fs0, cf0 := makeJoinOracleSnap(t, "gf0", f0)
		defer cf0()
		fs1, cf1 := makeJoinOracleSnap(t, "gf1", f1)
		defer cf1()

		for _, groupSide := range []uint8{0, 1} {
			for _, workers := range []int{1, 2} {
				var exec Exec
				cur, handled, err := CompressedDictEquiJoinInto(&exec, CompressedJoinSpec{
					FactSnaps: []*durable.Snapshot{fs0, fs1},
					FactCol:   0,
					DimSnaps:  []*durable.Snapshot{ds0, ds1},
					DimCol:    0,
					Grouped:   true,
					GroupSide: groupSide,
					GroupCol:  0,
					Outputs: []CompressedJoinOutput{
						{Header: "k", Kind: JoinOutputGroupKey, Side: groupSide, Col: 0},
						{Header: "cnt", Kind: JoinOutputCountStar},
					},
					Order:   []CompressedJoinOrder{{OutCol: 0}},
					Workers: workers,
				})
				if err != nil || !handled {
					t.Fatalf("side=%d workers=%d: handled=%v err=%v", groupSide, workers, handled, err)
				}
				got := make(map[string]int64)
				for cur.Next() {
					k := cur.Cell(0).text
					cnt, _ := cur.Cell(1).Int64()
					got[k] = cnt
				}
				if len(got) != len(want) {
					t.Fatalf("side=%d workers=%d grouped got=%v want=%v", groupSide, workers, got, want)
				}
				for k, wc := range want {
					if got[k] != wc {
						t.Fatalf("side=%d workers=%d key=%q got=%d want=%d", groupSide, workers, k, got[k], wc)
					}
				}
				if exec.Stats.JoinPairs != 0 || exec.ColumnarCompressedStats().JoinFreqFastPath != 2 {
					t.Fatalf("side=%d workers=%d expected 0 pairs & 2 freq stripes, got stats=%+v cstats=%+v",
						groupSide, workers, exec.Stats, exec.ColumnarCompressedStats())
				}
			}
		}
	})

	t.Run("ungrouped_count_col_nullable_dim_and_fact_zero_pairs", func(t *testing.T) {
		repeatBools := func(pat []bool, reps int) []bool {
			out := make([]bool, 0, len(pat)*reps)
			for range reps {
				out = append(out, pat...)
			}
			return out
		}
		dKeys := repeatStrings([]string{"a", "a", "b", "b", "c", "a"}, 16)
		dPresent := repeatBools([]bool{true, false, true, true, false, true}, 16)
		fKeys := repeatStrings([]string{"a", "b", "a", "d", "c", "b"}, 16)
		fPresent := repeatBools([]bool{true, false, false, true, true, true}, 16)

		dimSnap, closeDim := makeJoinTwoColSnap(t, "cd", dKeys, dPresent)
		defer closeDim()
		factSnap, closeFact := makeJoinTwoColSnap(t, "cf", fKeys, fPresent)
		defer closeFact()

		var wantDim, wantFact int64
		for di, dk := range dKeys {
			for fi, fk := range fKeys {
				if dk != fk {
					continue
				}
				if dPresent[di] {
					wantDim++
				}
				if fPresent[fi] {
					wantFact++
				}
			}
		}

		for _, tc := range []struct {
			name string
			side uint8
			want int64
		}{
			{"dim_col", 1, wantDim},
			{"fact_col", 0, wantFact},
		} {
			var exec Exec
			cur, handled, err := CompressedDictEquiJoinInto(&exec, CompressedJoinSpec{
				FactSnaps: []*durable.Snapshot{factSnap},
				FactCol:   0,
				DimSnaps:  []*durable.Snapshot{dimSnap},
				DimCol:    0,
				Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountCol, Side: tc.side, Col: 1}},
			})
			if err != nil || !handled || !cur.Next() {
				t.Fatalf("%s: handled=%v err=%v", tc.name, handled, err)
			}
			got, _ := exec.Result.Columns[0].Cells[0].Int64()
			if got != tc.want {
				t.Fatalf("%s got=%d want=%d", tc.name, got, tc.want)
			}
			if exec.Stats.JoinPairs != 0 || exec.ColumnarCompressedStats().JoinFreqFastPath == 0 {
				t.Fatalf("%s expected zero-pair freq path, got stats=%+v cstats=%+v", tc.name, exec.Stats, exec.ColumnarCompressedStats())
			}
		}
	})
}

func BenchmarkEncodedJoin(b *testing.B) {
	b.Run("HotKey_1024x1024_CountStar", func(b *testing.B) {
		const n = 1024
		hot := repeatStrings([]string{"hot"}, n)
		var tb testing.T
		dimSnap, closeDim := makeJoinOracleSnap(&tb, "bd_hot", hot)
		defer closeDim()
		factSnap, closeFact := makeJoinOracleSnap(&tb, "bf_hot", hot)
		defer closeFact()
		spec := CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    0,
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		}
		var exec Exec
		// Warm up.
		if _, ok, err := CompressedDictEquiJoinInto(&exec, spec); err != nil || !ok {
			b.Fatalf("warmup: ok=%v err=%v", ok, err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, ok, err := CompressedDictEquiJoinInto(&exec, spec)
			if err != nil || !ok || !cur.Next() {
				b.Fatalf("join: ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("Dict_8keys_256x4096_CountStar", func(b *testing.B) {
		dimVals := repeatStrings([]string{"s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7"}, 32)
		factVals := repeatStrings([]string{"s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7"}, 512)
		var tb testing.T
		dimSnap, closeDim := makeJoinOracleSnap(&tb, "bd_d8", dimVals)
		defer closeDim()
		factSnap, closeFact := makeJoinOracleSnap(&tb, "bf_d8", factVals)
		defer closeFact()
		spec := CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    0,
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		}
		var exec Exec
		if _, ok, err := CompressedDictEquiJoinInto(&exec, spec); err != nil || !ok {
			b.Fatalf("warmup: ok=%v err=%v", ok, err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, ok, err := CompressedDictEquiJoinInto(&exec, spec)
			if err != nil || !ok || !cur.Next() {
				b.Fatalf("join: ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("GroupedJoinKey_1024x1024_CountStar", func(b *testing.B) {
		dimVals := repeatStrings([]string{"g0", "g1", "g2", "g3", "g4", "g5", "g6", "g7"}, 128)
		factVals := repeatStrings([]string{"g0", "g1", "g2", "g3", "g4", "g5", "g6", "g7"}, 128)
		var tb testing.T
		dimSnap, closeDim := makeJoinOracleSnap(&tb, "bd_g1k", dimVals)
		defer closeDim()
		factSnap, closeFact := makeJoinOracleSnap(&tb, "bf_g1k", factVals)
		defer closeFact()
		spec := CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    0,
			Grouped:   true,
			GroupSide: 0,
			GroupCol:  0,
			Outputs: []CompressedJoinOutput{
				{Header: "k", Kind: JoinOutputGroupKey, Side: 0, Col: 0},
				{Header: "cnt", Kind: JoinOutputCountStar},
			},
		}
		var exec Exec
		if _, ok, err := CompressedDictEquiJoinInto(&exec, spec); err != nil || !ok {
			b.Fatalf("warmup: ok=%v err=%v", ok, err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, ok, err := CompressedDictEquiJoinInto(&exec, spec)
			if err != nil || !ok || !cur.Next() {
				b.Fatalf("join: ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("CountCol_DimNullable_1024x1024", func(b *testing.B) {
		const n = 1024
		dimVals := repeatStrings([]string{"k0", "k1", "k2", "k3"}, n/4)
		dimPresent := make([]bool, n)
		for i := range n {
			dimPresent[i] = i%5 != 0
		}
		factVals := repeatStrings([]string{"k0", "k1", "k2", "k3"}, n/4)
		var tb testing.T
		dimSnap, closeDim := makeJoinTwoColSnap(&tb, "bd_cc1k", dimVals, dimPresent)
		defer closeDim()
		factSnap, closeFact := makeJoinOracleSnap(&tb, "bf_cc1k", factVals)
		defer closeFact()
		spec := CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    0,
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountCol, Side: 1, Col: 1}},
		}
		var exec Exec
		if _, ok, err := CompressedDictEquiJoinInto(&exec, spec); err != nil || !ok {
			b.Fatalf("warmup: ok=%v err=%v", ok, err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, ok, err := CompressedDictEquiJoinInto(&exec, spec)
			if err != nil || !ok || !cur.Next() {
				b.Fatalf("join: ok=%v err=%v", ok, err)
			}
		}
	})
}

func TestCompressedJoinDoDSingleKeyAndProjectedCRCCleanup(t *testing.T) {
	dir := t.TempDir()
	dimSpec := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "label", Type: columnbatch.TypeBytes},
	}
	dimTbl, dimF := openExecTestTable(t, filepath.Join(dir, "d.vjc"), dimSpec)
	defer func() { _ = dimTbl.Close(); _ = dimF.Close() }()
	const nDim = 64
	var dwb columnbatch.WideBatch
	dwb.ResetSchema(dimSpec...)
	dnw := columnbatch.NullWords(nDim)
	dwb.Cols[0].Nulls, dwb.Cols[0].I64 = make([]uint64, dnw), make([]int64, nDim)
	dwb.Cols[1].Nulls, dwb.Cols[1].Refs = make([]uint64, dnw), make([]uint64, nDim)
	dwb.Cols[2].Nulls, dwb.Cols[2].Refs = make([]uint64, dnw), make([]uint64, nDim)
	dKeys := make([][]byte, nDim)
	for i := range nDim {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i+1))
		dKeys[i] = k
		dwb.Cols[0].I64[i] = int64(i)
		h := "h" + string(rune('a'+i%26)) + string(rune('0'+i/26))
		o1 := len(dwb.Cols[1].Arena)
		dwb.Cols[1].Arena = append(dwb.Cols[1].Arena, h...)
		dwb.Cols[1].Refs[i] = columnbatch.PackRef(o1, len(h))
		l := "lbl"
		o2 := len(dwb.Cols[2].Arena)
		dwb.Cols[2].Arena = append(dwb.Cols[2].Arena, l...)
		dwb.Cols[2].Refs[i] = columnbatch.PackRef(o2, len(l))
	}
	dwb.Cols[0].Rows, dwb.Cols[1].Rows, dwb.Cols[2].Rows, dwb.Rows = nDim, nDim, nDim, nDim
	if err := dimTbl.PutColumnarWideBatch(dKeys, &dwb, nil, nil); err != nil {
		t.Fatal(err)
	}
	var dimSnap durable.Snapshot
	if err := dimTbl.SnapshotInto(&dimSnap); err != nil {
		t.Fatal(err)
	}
	defer dimSnap.Close()

	factSpec := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "other_id", Type: columnbatch.TypeInt64},
	}
	factTbl, factF := openExecTestTable(t, filepath.Join(dir, "f.vjc"), factSpec)
	defer func() { _ = factTbl.Close(); _ = factF.Close() }()
	const nFact = 4096
	var fwb columnbatch.WideBatch
	fwb.ResetSchema(factSpec...)
	fnw := columnbatch.NullWords(nFact)
	fwb.Cols[0].Nulls, fwb.Cols[0].I64 = make([]uint64, fnw), make([]int64, nFact)
	fwb.Cols[1].Nulls, fwb.Cols[1].I64 = make([]uint64, fnw), make([]int64, nFact)
	fKeys := make([][]byte, nFact)
	wantMatch := int64(0)
	for i := range nFact {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i+1))
		fKeys[i] = k
		fwb.Cols[0].I64[i] = int64(i + 1)
		if i%31 == 0 {
			fwb.Cols[1].SetNull(i)
			continue
		}
		v := int64(i % nDim)
		fwb.Cols[1].I64[i] = v
		if v == 3 {
			wantMatch++
		}
	}
	fwb.Cols[0].Rows, fwb.Cols[1].Rows, fwb.Rows = nFact, nFact, nFact
	if err := factTbl.PutColumnarWideBatch(fKeys, &fwb, nil, nil); err != nil {
		t.Fatal(err)
	}
	var factSnap durable.Snapshot
	if err := factTbl.SnapshotInto(&factSnap); err != nil {
		t.Fatal(err)
	}
	defer factSnap.Close()

	targetHost := []byte("h" + string(rune('a'+3)) + "0")
	var ex Exec
	for _, tc := range []struct {
		name string
		mode columnbatch.JoinMode
		want int64
	}{
		{"inner", columnbatch.JoinInner, wantMatch},
		{"semi", columnbatch.JoinSemi, wantMatch},
		{"anti", columnbatch.JoinAnti, int64(nFact) - wantMatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cur, handled, err := CompressedDictEquiJoinInto(&ex, CompressedJoinSpec{
				JoinMode:  tc.mode,
				FactSnaps: []*durable.Snapshot{&factSnap},
				FactCol:   1,
				DimSnaps:  []*durable.Snapshot{&dimSnap},
				DimCol:    0,
				DimPreds:  []CompressedPredicate{{Kind: PredBytesEq, Col: 1, BytesVal: targetHost}},
				Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
			})
			if err != nil || !handled || !cur.Next() {
				t.Fatalf("%s: handled=%v err=%v", tc.name, handled, err)
			}
			got, _ := cur.Cell(0).Int64()
			if got != tc.want {
				t.Fatalf("%s: got=%d want=%d", tc.name, got, tc.want)
			}
			sc := ex.file.ensureColumnar()
			if sc.cSc.verifyProjected {
				t.Fatalf("%s: verifyProjected leaked after join exit", tc.name)
			}
			for wi := range sc.workers {
				if sc.workers[wi].cSc.verifyProjected {
					t.Fatalf("%s: worker %d verifyProjected leaked", tc.name, wi)
				}
			}
		})
	}
}
