package query

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func buildAdaptiveTestSnap(tb testing.TB, rows int, gen func(i int) (grp int64, grpNull bool, val int64, valNull bool)) *durable.Snapshot {
	tb.Helper()
	f, err := os.OpenFile(filepath.Join(tb.TempDir(), "adaptive.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		tb.Fatalf("OpenFile: %v", err)
	}
	tb.Cleanup(func() { _ = f.Close() })
	specs := []columnbatch.ColSpec{
		{Name: "grp", Type: columnbatch.TypeInt64},
		{Name: "val", Type: columnbatch.TypeInt64},
	}
	coll, err := durable.Create(f, durable.Options{ColumnarCols: specs})
	if err != nil {
		tb.Fatalf("durable.Create: %v", err)
	}
	tb.Cleanup(func() { _ = coll.Close() })

	const maxStripe = 65536
	var wb columnbatch.WideBatch
	for start := 0; start < rows; start += maxStripe {
		n := min(maxStripe, rows-start)
		wb.ResetSchema(specs...)
		nw := columnbatch.NullWords(n)
		for i := range wb.Cols {
			wb.Cols[i].Rows = n
			wb.Cols[i].Nulls = make([]uint64, nw)
		}
		wb.Cols[0].I64 = make([]int64, n)
		wb.Cols[1].I64 = make([]int64, n)
		keys := make([][]byte, n)
		for i := range n {
			row := start + i
			var kb [8]byte
			binary.BigEndian.PutUint64(kb[:], uint64(row+1))
			keys[i] = append([]byte(nil), kb[:]...)
			g, gn, v, vn := gen(row)
			if gn {
				wb.Cols[0].SetNull(i)
			} else {
				wb.Cols[0].I64[i] = g
			}
			if vn {
				wb.Cols[1].SetNull(i)
			} else {
				wb.Cols[1].I64[i] = v
			}
		}
		wb.Rows = n
		if err := coll.PutColumnarWideBatch(keys, &wb, nil, nil); err != nil {
			tb.Fatalf("PutColumnarWideBatch: %v", err)
		}
	}
	snap, err := coll.Snapshot()
	if err != nil {
		tb.Fatalf("Snapshot: %v", err)
	}
	tb.Cleanup(func() { _ = snap.Close() })
	return snap
}

func TestVCSBOffHeapCacheAndScratchPool(t *testing.T) {
	snap := buildAdaptiveTestSnap(t, 8192, func(i int) (int64, bool, int64, bool) {
		if i < vcsbMorselRows {
			return 0, true, int64(i), false
		}
		return int64(i % 16), false, int64(i * 3), i%13 == 0
	})
	a, b, _, _, ok := acquireVCSBCachedCols(snap, 0, 1)
	if !ok {
		t.Fatal("acquireVCSBCachedCols failed")
	}
	defer a.offHeap.release()
	defer b.offHeap.release()

	if a.offHeap == nil || a.offHeap.slice == nil {
		t.Fatal("expected non-nil off-heap slice for col 0")
	}
	if b.offHeap == nil || b.offHeap.slice == nil {
		t.Fatal("expected non-nil off-heap slice for col 1")
	}
	if !a.morselAllNull[0] || a.morselAllNull[1] {
		t.Fatalf("unexpected morselAllNull=%v, want [true false]", a.morselAllNull)
	}

	ps, err := getVCSBPipeScratch()
	if err != nil {
		t.Fatalf("getVCSBPipeScratch: %v", err)
	}
	putVCSBPipeScratch(ps)
	prev := runtime.GOMAXPROCS(1)
	allocs := testing.AllocsPerRun(50, func() {
		p, err := getVCSBPipeScratch()
		if err != nil {
			t.Fatal(err)
		}
		putVCSBPipeScratch(p)
	})
	runtime.GOMAXPROCS(prev)
	if allocs != 0 {
		t.Fatalf("vcsbPipeScratch warm allocs/run = %v, want 0", allocs)
	}
}

func TestVCSBAdaptiveFilterAggZoneSkipAndLateMat(t *testing.T) {
	const rows = 65536 // 16 morsels of 4096 rows (single wide stripe)
	snap := buildAdaptiveTestSnap(t, rows, func(i int) (int64, bool, int64, bool) {
		m := i / vcsbMorselRows
		switch {
		case m < 6:
			// Completely below 100 -> zone-map skipped for > 100.
			return int64(i % 50), false, int64(i), false
		case m < 12:
			// Selective (~2% match > 100) -> late materialization gather.
			if i%50 == 0 {
				return 500, false, int64(i * 2), false
			}
			return 10, false, int64(i), false
		default:
			// High selectivity (100% match > 100) -> direct SIMD.
			return 900, false, int64(i * 3), false
		}
	})
	fCol, vCol, _, _, ok := acquireVCSBCachedCols(snap, 0, 1)
	if !ok {
		t.Fatal("acquireVCSBCachedCols failed")
	}
	defer fCol.offHeap.release()
	defer vCol.offHeap.release()

	// 1. Unsatisfiable predicate -> all morsels skipped.
	if !vcsbAllMorselsSkipped(&fCol, Gt, 999999) {
		t.Fatal("expected all morsels skipped for > 999999")
	}
	resSkip, stSkip, ok := runVCSBAdaptiveFilterAgg(vcsbSimpleFilterAgg{op: Gt, lit: 999999, hasVal: true}, &fCol, &vCol, false)
	if !ok {
		t.Fatal("runVCSBAdaptiveFilterAgg skip failed")
	}
	if resSkip.Count != 0 || resSkip.Sum != 0 || stSkip.MorselsZoneSkipped != stSkip.MorselsTotal {
		t.Fatalf("skip mismatch: res=%+v stats=%+v", resSkip, stSkip)
	}

	// 2. Mixed zone-skip + late-mat + direct-SIMD predicate (> 100).
	if vcsbAllMorselsSkipped(&fCol, Gt, 100) {
		t.Fatal("unexpected all-skip for > 100")
	}
	res, st, ok := runVCSBAdaptiveFilterAgg(vcsbSimpleFilterAgg{op: Gt, lit: 100, hasVal: true}, &fCol, &vCol, false)
	if !ok {
		t.Fatal("runVCSBAdaptiveFilterAgg mixed failed")
	}
	if st.MorselsZoneSkipped == 0 || st.MorselsLateMat == 0 || st.MorselsDirectSIMD == 0 {
		t.Fatalf("expected all 3 adaptive modes, got stats=%+v", st)
	}
	fVals := fCol.offHeap.slice.Data()
	vVals := vCol.offHeap.slice.Data()
	var wantCnt uint64
	var wantSum int64
	for i := range fVals {
		if fVals[i] > 100 {
			wantCnt++
			wantSum += vVals[i]
		}
	}
	if res.Count != wantCnt || res.Sum != wantSum {
		t.Fatalf("adaptive mismatch: got=(c=%d s=%d) want=(c=%d s=%d)", res.Count, res.Sum, wantCnt, wantSum)
	}
}

func TestVCSBAdaptiveGroupedAggDenseAndHashSpill(t *testing.T) {
	// 1. Dense keys [0, 32).
	snapDense := buildAdaptiveTestSnap(t, 16384, func(i int) (int64, bool, int64, bool) {
		return int64(i % 32), false, int64(i + 1), false
	})
	gCol, vCol, _, _, ok := acquireVCSBCachedCols(snapDense, 0, 1)
	if !ok {
		t.Fatal("acquireVCSBCachedCols dense failed")
	}
	defer gCol.offHeap.release()
	defer vCol.offHeap.release()

	outDense, _, err := runVCSBAdaptiveGroupedAgg(&gCol, &vCol, true, 64)
	if err != nil {
		t.Fatalf("runVCSBAdaptiveGroupedAgg dense: %v", err)
	}
	defer outDense.Release()
	if outDense.IsHash || outDense.GroupCount != 32 {
		t.Fatalf("expected dense 32 groups, got isHash=%v count=%d", outDense.IsHash, outDense.GroupCount)
	}
	var wantSum [32]int64
	var wantCnt [32]uint64
	for i := range 16384 {
		k := i % 32
		wantCnt[k]++
		wantSum[k] += int64(i + 1)
	}
	for k := range 32 {
		if outDense.DenseCounts[0][k] != wantCnt[k] || outDense.DenseVals[1][k] != wantSum[k] {
			t.Fatalf("dense group %d mismatch: got=(%d,%d) want=(%d,%d)",
				k, outDense.DenseCounts[0][k], outDense.DenseVals[1][k], wantCnt[k], wantSum[k])
		}
	}

	// 2. Dense -> off-heap hash spill (early morsel dense, later morsel out-of-range + negative + NULLs).
	snapSpill := buildAdaptiveTestSnap(t, 16384, func(i int) (int64, bool, int64, bool) {
		if i%29 == 0 {
			return 0, true, int64(i), false
		}
		if i < vcsbMorselRows {
			return int64(i % 16), false, int64(i), i%17 == 0
		}
		if i%2 == 0 {
			return int64(5000 + (i % 50)), false, int64(i), false
		}
		return int64(-(i % 20) - 1), false, int64(i), false
	})
	sgCol, svCol, _, _, ok := acquireVCSBCachedCols(snapSpill, 0, 1)
	if !ok {
		t.Fatal("acquireVCSBCachedCols spill failed")
	}
	defer sgCol.offHeap.release()
	defer svCol.offHeap.release()

	outSpill, stSpill, err := runVCSBAdaptiveGroupedAgg(&sgCol, &svCol, true, 64)
	if err != nil {
		t.Fatalf("runVCSBAdaptiveGroupedAgg spill: %v", err)
	}
	defer outSpill.Release()
	if !outSpill.IsHash || stSpill.DenseSpillsToHash == 0 {
		t.Fatalf("expected dense->hash spill, got isHash=%v stats=%+v", outSpill.IsHash, stSpill)
	}
	wantMap := make(map[int64]struct {
		cnt uint64
		sum int64
	})
	gv, vv := sgCol.offHeap.slice.Data(), svCol.offHeap.slice.Data()
	for i := range gv {
		if sgCol.hasNulls && (sgCol.nulls[i>>6]&(1<<uint(i&63))) != 0 {
			continue
		}
		st := wantMap[gv[i]]
		st.cnt++
		if !svCol.hasNulls || (svCol.nulls[i>>6]&(1<<uint(i&63))) == 0 {
			st.sum += vv[i]
		}
		wantMap[gv[i]] = st
	}
	if outSpill.GroupCount != len(wantMap) {
		t.Fatalf("spill group count=%d want=%d", outSpill.GroupCount, len(wantMap))
	}
	seen := 0
	for slot, cnt := range outSpill.HashCounts {
		if cnt == 0 {
			continue
		}
		seen++
		k := outSpill.HashKeys[slot]
		w, exists := wantMap[k]
		if !exists || cnt != w.cnt || outSpill.HashVals[1][slot] != w.sum {
			t.Fatalf("spill key=%d got=(%d,%d) want=(%d,%d)", k, cnt, outSpill.HashVals[1][slot], w.cnt, w.sum)
		}
	}
	if seen != len(wantMap) {
		t.Fatalf("spill seen=%d want=%d", seen, len(wantMap))
	}
}

func BenchmarkVCSBAdaptiveFilterAgg64k(b *testing.B) {
	const rows = 65536
	snap := buildAdaptiveTestSnap(b, rows, func(i int) (int64, bool, int64, bool) {
		m := i / vcsbMorselRows
		if m < 10 {
			return int64(i % 50), false, int64(i), false
		}
		if i%50 == 0 {
			return 500, false, int64(i * 2), false
		}
		return 10, false, int64(i), false
	})
	fCol, vCol, _, _, ok := acquireVCSBCachedCols(snap, 0, 1)
	if !ok {
		b.Fatal("acquireVCSBCachedCols failed")
	}
	defer fCol.offHeap.release()
	defer vCol.offHeap.release()

	spec := vcsbSimpleFilterAgg{op: Gt, lit: 100, hasVal: true}
	var sinkRes exprjit.EvalResult
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var ok bool
		sinkRes, _, ok = runVCSBAdaptiveFilterAgg(spec, &fCol, &vCol, false)
		if !ok {
			b.Fatal("runVCSBAdaptiveFilterAgg failed")
		}
	}
	_ = sinkRes
}
