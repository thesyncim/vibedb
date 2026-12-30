package query

import (
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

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
			FactSnaps: []*durable.Snapshot{&factSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{&dimSnap},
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
				FactSnaps: []*durable.Snapshot{&fs0, &fs1},
				FactCol:   0,
				DimSnaps:  []*durable.Snapshot{&ds0, &ds1},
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
			FactSnaps: []*durable.Snapshot{&fs},
			FactCol:   0,
			FactPreds: []CompressedPredicate{{Kind: PredBytesEq, Col: 0, BytesVal: []byte("alpha")}},
			DimSnaps:  []*durable.Snapshot{&ds},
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
			FactSnaps: []*durable.Snapshot{&fs},
			FactCol:   0,
			FactPreds: []CompressedPredicate{{Kind: PredBytesEq, Col: 0, BytesVal: []byte("gamma")}},
			DimSnaps:  []*durable.Snapshot{&ds},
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
			FactSnaps: []*durable.Snapshot{&fs},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{&ds},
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
			FactSnaps: []*durable.Snapshot{&factSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{&dimSnap},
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
			FactSnaps: []*durable.Snapshot{&factSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{&dimSnap},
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
}
