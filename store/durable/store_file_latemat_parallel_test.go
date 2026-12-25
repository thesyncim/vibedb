package durable

import (
	"bytes"
	"cmp"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildParallelLateMatTable(tb testing.TB, rows int) (*Table, *Snapshot) {
	tb.Helper()
	f, err := os.Create(filepath.Join(tb.TempDir(), "morsel.vjc"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = f.Close() })
	tbl, err := Create(f, Options{ResidentBytes: 128 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })

	countries := []string{"AU", "BR", "CA", "DE", "ES", "FR", "GB", "IN", "JP", "NL", "SG", "US"}
	rng := rand.New(rand.NewPCG(4242, 7777))
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := at; i < end; i++ {
				doc := fmt.Appendf(nil,
					`{"id":%d,"amount":%d,"country":%q,"status":"ok"}`,
					i, 1+rng.IntN(10000), countries[i%len(countries)],
				)
				if err := b.Put(fmt.Appendf(nil, "k%07d", i), doc); err != nil {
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
	return tbl, snap
}

func sortGroupRowsCanon(rows []storeio.LeafGroupRow) []storeio.LeafGroupRow {
	out := slices.Clone(rows)
	slices.SortFunc(out, func(a, b storeio.LeafGroupRow) int {
		switch {
		case a.IsNull && b.IsNull:
			return 0
		case a.IsNull:
			return 1
		case b.IsNull:
			return -1
		case a.IsIntKey && b.IsIntKey:
			return cmp.Compare(a.KeyInt, b.KeyInt)
		default:
			return bytes.Compare(a.KeyRaw, b.KeyRaw)
		}
	})
	return out
}

func TestMorselParallelLateMatParityAndZeroAllocSerial(t *testing.T) {
	const rows = 131072
	_, snap := buildParallelLateMatTable(t, rows)

	q := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("country"), Op: storeio.LeafPredEqString, Str: []byte("US")},
			{Key: []byte("amount"), Op: storeio.LeafPredRangeInt, IntLo: 2500, LoIncl: true, IntHi: 100000, HiIncl: true},
		},
	}
	specs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggSumInt, Key: []byte("amount")},
		{Op: storeio.LeafAggMinInt, Key: []byte("amount")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("amount")},
	}

	var sc DurableLateMatScratch
	defer sc.Close()
	var wantAcc [4]storeio.LeafAggAcc
	wantRes, err := snap.ExecuteLateMatAggWorkers(q, specs, wantAcc[:], &sc, 1)
	if err != nil || !wantRes.Handled {
		t.Fatalf("serial agg failed: res=%+v err=%v", wantRes, err)
	}
	if wantRes.Matched == 0 {
		t.Fatal("expected non-zero matched rows")
	}

	for _, w := range []int{2, 4, 8, 16} {
		var gotAcc [4]storeio.LeafAggAcc
		gotRes, err := snap.ExecuteLateMatAggWorkers(q, specs, gotAcc[:], &sc, w)
		if err != nil || !gotRes.Handled {
			t.Fatalf("agg w=%d failed: res=%+v err=%v", w, gotRes, err)
		}
		if gotRes != wantRes {
			t.Fatalf("agg w=%d res=%+v want=%+v", w, gotRes, wantRes)
		}
		if gotAcc != wantAcc {
			t.Fatalf("agg w=%d acc=%+v want=%+v", w, gotAcc, wantAcc)
		}
	}

	// GROUP BY parity across 1, 2, 4, 8, 16 workers.
	var gs DurableGroupByScratch
	defer gs.Close()
	gbQ := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("amount"), Op: storeio.LeafPredRangeInt, IntLo: 1000, LoIncl: true, IntHi: 100000, HiIncl: true},
		},
	}
	wantRows, wantGBRes, err := snap.ExecuteLateMatGroupByWorkers(gbQ, storeio.LeafGroupKey{Key: []byte("country")}, specs, &gs, 1)
	if err != nil || !wantGBRes.Handled {
		t.Fatalf("serial groupby failed: res=%+v err=%v", wantGBRes, err)
	}
	wantSorted := sortGroupRowsCanon(wantRows)
	for _, w := range []int{2, 4, 8, 16} {
		gotRows, gotRes, err := snap.ExecuteLateMatGroupByWorkers(gbQ, storeio.LeafGroupKey{Key: []byte("country")}, specs, &gs, w)
		if err != nil || !gotRes.Handled {
			t.Fatalf("groupby w=%d failed: res=%+v err=%v", w, gotRes, err)
		}
		if gotRes != wantGBRes {
			t.Fatalf("groupby w=%d res=%+v want=%+v", w, gotRes, wantGBRes)
		}
		if len(gotRows) != len(wantSorted) {
			t.Fatalf("groupby w=%d len=%d want=%d", w, len(gotRows), len(wantSorted))
		}
		for i := range wantSorted {
			if !bytes.Equal(gotRows[i].KeyRaw, wantSorted[i].KeyRaw) ||
				gotRows[i].Matched != wantSorted[i].Matched ||
				gotRows[i].Aggs != wantSorted[i].Aggs {
				t.Fatalf("groupby w=%d row %d mismatch: got=%+v want=%+v", w, i, gotRows[i], wantSorted[i])
			}
		}
	}

	// Zero-alloc gate on serial warm path.
	var zAcc [4]storeio.LeafAggAcc
	for range 2 {
		clear(zAcc[:])
		if _, err := snap.ExecuteLateMatAggWorkers(q, specs, zAcc[:], &sc, 1); err != nil {
			t.Fatal(err)
		}
	}
	if a := alloctest.PerRun(20, func() {
		clear(zAcc[:])
		if _, err := snap.ExecuteLateMatAggWorkers(q, specs, zAcc[:], &sc, 1); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("serial ExecuteLateMatAggWorkers allocated %.2f allocs/run, want 0", a)
	}
}

func BenchmarkMorselParallelLateMat(b *testing.B) {
	const rows = 262144
	_, snap := buildParallelLateMatTable(b, rows)

	q := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("country"), Op: storeio.LeafPredEqString, Str: []byte("US")},
			{Key: []byte("amount"), Op: storeio.LeafPredRangeInt, IntLo: 2500, LoIncl: true, IntHi: 100000, HiIncl: true},
		},
	}
	gbQ := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("amount"), Op: storeio.LeafPredRangeInt, IntLo: 1000, LoIncl: true, IntHi: 100000, HiIncl: true},
		},
	}
	specs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggSumInt, Key: []byte("amount")},
		{Op: storeio.LeafAggMinInt, Key: []byte("amount")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("amount")},
	}

	var sc DurableLateMatScratch
	defer sc.Close()
	var gs DurableGroupByScratch
	defer gs.Close()

	for _, w := range []int{1, 2, 4, 8, 16} {
		b.Run(fmt.Sprintf("Agg_262k/w=%d", w), func(b *testing.B) {
			var acc [4]storeio.LeafAggAcc
			if _, err := snap.ExecuteLateMatAggWorkers(q, specs, acc[:], &sc, w); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				clear(acc[:])
				if _, err := snap.ExecuteLateMatAggWorkers(q, specs, acc[:], &sc, w); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("GroupBy_262k/w=%d", w), func(b *testing.B) {
			if _, _, err := snap.ExecuteLateMatGroupByWorkers(gbQ, storeio.LeafGroupKey{Key: []byte("country")}, specs, &gs, w); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := snap.ExecuteLateMatGroupByWorkers(gbQ, storeio.LeafGroupKey{Key: []byte("country")}, specs, &gs, w); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
