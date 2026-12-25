package query

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestEddiesFilterParityAndReordering(t *testing.T) {
	const morsels = 128
	const totalRows = morsels * VecVMVectorLen
	rng := rand.New(rand.NewPCG(31, 47))

	colHash := make([]int64, totalRows)
	colRange := make([]int64, totalRows)
	colDict := make([]uint32, totalRows)
	for i := range totalRows {
		colHash[i] = int64(rng.IntN(100000))
		colRange[i] = int64(rng.IntN(100))
		colDict[i] = uint32(rng.IntN(50)) // ~2% pass for == 7
	}
	nullHash := makeNullBitmap(totalRows, 41)
	nullRange := makeNullBitmap(totalRows, 53)
	nullDict := makeNullBitmap(totalRows, 67)

	// Deliberately bad static order:
	//   pred 0: expensive HashMod, ~90% pass (mod 10 != 0 -> use mod 100 >= 0; wait mod 10 == 0 is 10% pass,
	//           so use Rounds=16, mod=2 == 0 (~50% pass) vs cheap dict ~2% pass!)
	preds := []EddiesPredicate{
		{Kind: EddiesPredI64HashMod, ColIdx: 0, Rounds: 16, Imm: 2, Imm2: 0}, // pred 0: expensive ~50% pass
		{Kind: EddiesPredI64Range, ColIdx: 1, Imm: 10, Imm2: 59},             // pred 1: medium ~50% pass
		{Kind: EddiesPredDictEq, ColIdx: 0, Imm: 7},                          // pred 2: cheap ~2% pass
	}

	ef := NewEddiesFilter(preds, EddiesReorderInterval)
	out := make([]uint16, VecVMVectorLen)
	var sub EddiesBatch
	sub.I64 = make([][]int64, 2)
	sub.U32 = make([][]uint32, 1)

	for m := range morsels {
		off := m * VecVMVectorLen
		sub.I64[0] = colHash[off : off+VecVMVectorLen]
		sub.I64[1] = colRange[off : off+VecVMVectorLen]
		sub.U32[0] = colDict[off : off+VecVMVectorLen]
		sub.Rows = VecVMVectorLen
		gotLen := ef.EvalMorsel(&sub, out)

		var want []uint16
		for i := range VecVMVectorLen {
			if eddiesHashWork(sub.I64[0][i], 16)%2 == 0 &&
				sub.I64[1][i] >= 10 && sub.I64[1][i] <= 59 &&
				sub.U32[0][i] == 7 {
				want = append(want, uint16(i))
			}
		}
		if !slices.Equal(out[:gotLen], want) {
			t.Fatalf("morsel %d parity mismatch: got %v, want %v", m, out[:gotLen], want)
		}
	}

	snap := ef.Snapshot()
	if snap.Reorders == 0 {
		t.Fatalf("expected EddiesFilter to reorder from bad static order, got reorders=0 order=%v stats=%+v", snap.Order, snap.Stats)
	}
	if snap.Order[0] != 2 {
		t.Fatalf("expected cheap selective dict predicate (2) first, got order=%v stats=%+v", snap.Order, snap.Stats)
	}
	if snap.Order[2] != 0 {
		t.Fatalf("expected expensive HashMod predicate (0) last, got order=%v stats=%+v", snap.Order, snap.Stats)
	}

	// Null parity verification.
	fullBatch := &EddiesBatch{
		I64:      [][]int64{colHash, colRange},
		I64Nulls: [][]uint64{nullHash, nullRange},
		U32:      [][]uint32{colDict},
		U32Nulls: [][]uint64{nullDict},
		Rows:     totalRows,
	}
	ef.Reset()
	var gotRows []int
	ef.EvalAllMorsels(fullBatch, func(offset int, sel []uint16) {
		for _, r := range sel {
			gotRows = append(gotRows, offset+int(r))
		}
	})
	var wantRows []int
	for i := range totalRows {
		if bitIsSet(nullHash, i) || bitIsSet(nullRange, i) || bitIsSet(nullDict, i) {
			continue
		}
		if eddiesHashWork(colHash[i], 16)%2 == 0 &&
			colRange[i] >= 10 && colRange[i] <= 59 &&
			colDict[i] == 7 {
			wantRows = append(wantRows, i)
		}
	}
	if !slices.Equal(gotRows, wantRows) {
		t.Fatalf("null parity mismatch: got %d rows, want %d rows", len(gotRows), len(wantRows))
	}
}

func TestEddiesFilterZeroAllocWarm(t *testing.T) {
	const totalRows = 32 * VecVMVectorLen
	col0 := make([]int64, totalRows)
	col1 := make([]int64, totalRows)
	colDict := make([]uint32, totalRows)
	for i := range totalRows {
		col0[i] = int64(i % 100)
		col1[i] = int64(i % 50)
		colDict[i] = uint32(i % 20)
	}
	preds := []EddiesPredicate{
		{Kind: EddiesPredI64HashMod, ColIdx: 0, Rounds: 4, Imm: 2, Imm2: 0},
		{Kind: EddiesPredI64Range, ColIdx: 1, Imm: 5, Imm2: 40},
		{Kind: EddiesPredDictEq, ColIdx: 0, Imm: 3},
	}
	ef := NewEddiesFilter(preds, EddiesReorderInterval)
	batch := &EddiesBatch{
		I64:  [][]int64{col0, col1},
		U32:  [][]uint32{colDict},
		Rows: totalRows,
	}
	out := make([]uint16, VecVMVectorLen)
	sub := EddiesBatch{
		I64:  [][]int64{col0[:VecVMVectorLen], col1[:VecVMVectorLen]},
		U32:  [][]uint32{colDict[:VecVMVectorLen]},
		Rows: VecVMVectorLen,
	}
	// Warm up once.
	ef.EvalAllMorsels(batch, nil)
	allocsAll := alloctest.PerRun(50, func() {
		ef.Reset()
		ef.EvalAllMorsels(batch, nil)
	})
	if allocsAll != 0 {
		t.Fatalf("EvalAllMorsels allocated %.2f allocs/run, want 0.00", allocsAll)
	}
	allocsOne := alloctest.PerRun(200, func() {
		ef.EvalMorsel(&sub, out)
	})
	if allocsOne != 0 {
		t.Fatalf("EvalMorsel allocated %.2f allocs/run, want 0.00", allocsOne)
	}
}

func TestAdaptiveGroupByDenseAndPromotionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))

	// 1. Dense [0, 1024) stays direct.
	g := NewAdaptiveInt64GroupBy(2048, true)
	keys := make([]int64, 8192)
	vals := make([]int64, 8192)
	for i := range keys {
		keys[i] = int64(rng.IntN(1024))
		vals[i] = int64(rng.IntN(1000) - 500)
	}
	g.AddInt64Batch(keys, vals, nil)
	if g.Mode() != AdaptiveGroupModeDirect || g.Promotions() != 0 {
		t.Fatalf("dense [0,1024): mode=%d promotions=%d, want Direct/0", g.Mode(), g.Promotions())
	}
	assertGroupParity(t, g, keys, vals, nil, nil)

	// 2. Offset dense [1_000_000, 1_001_500) anchored at 1_000_000 stays direct.
	g.Reset()
	for i := range keys {
		keys[i] = 1_000_000 + int64(rng.IntN(1500))
	}
	keys[0] = 1_000_000
	g.AddInt64Batch(keys, vals, nil)
	if g.Mode() != AdaptiveGroupModeDirect || g.Promotions() != 0 {
		t.Fatalf("offset dense: mode=%d promotions=%d, want Direct/0", g.Mode(), g.Promotions())
	}
	assertGroupParity(t, g, keys, vals, nil, nil)

	// 3. Mid-query promotion (dense prefix + sparse/extreme keys including MinInt64/MaxInt64).
	g.Reset()
	mixKeys := make([]int64, 16384)
	mixVals := make([]int64, 16384)
	for i := range mixKeys {
		if i < 4096 {
			mixKeys[i] = int64(rng.IntN(500))
		} else {
			mixKeys[i] = int64(rng.IntN(100000) - 50000)
		}
		mixVals[i] = int64(rng.IntN(2000) - 1000)
	}
	mixKeys[9000] = math.MinInt64
	mixKeys[9001] = math.MaxInt64
	g.AddInt64Batch(mixKeys[:2048], mixVals[:2048], nil)
	if g.Mode() != AdaptiveGroupModeDirect {
		t.Fatalf("expected Direct before expansion, got %d", g.Mode())
	}
	g.AddInt64Batch(mixKeys[2048:], mixVals[2048:], nil)
	if g.Mode() != AdaptiveGroupModeSwiss || g.Promotions() != 1 {
		t.Fatalf("expected Swiss/1 after expansion, got mode=%d promotions=%d", g.Mode(), g.Promotions())
	}
	assertGroupParity(t, g, mixKeys, mixVals, nil, nil)

	// 4. Nullable mid-batch promotion parity (with key nulls, val nulls, and sel vector).
	g.Reset()
	kn := makeNullBitmap(len(mixKeys), 17)
	vn := makeNullBitmap(len(mixKeys), 23)
	sel := make([]uint16, 0, 5000)
	for i := 0; i < len(mixKeys); i += 3 {
		sel = append(sel, uint16(i))
	}
	g.AddInt64BatchNullable(mixKeys, mixVals, kn, vn, sel)
	if g.Mode() != AdaptiveGroupModeSwiss {
		t.Fatalf("expected Swiss after nullable expansion, got %d", g.Mode())
	}
	assertGroupParity(t, g, mixKeys, mixVals, kn, vn, sel...)

	// 5. Reset returns to Direct while preserving swiss slab for zero-alloc reuse.
	g.Reset()
	if g.Mode() != AdaptiveGroupModeDirect || g.Len() != 0 {
		t.Fatalf("after Reset: mode=%d len=%d, want Direct/0", g.Mode(), g.Len())
	}
	g.AddInt64Batch(keys, vals, nil)
	if g.Mode() != AdaptiveGroupModeDirect {
		t.Fatalf("dense query after Reset should stay Direct, got %d", g.Mode())
	}
	assertGroupParity(t, g, keys, vals, nil, nil)
}

func assertGroupParity(t *testing.T, g *AdaptiveInt64GroupBy, keys, vals []int64, keyNulls, valNulls []uint64, sel ...uint16) {
	t.Helper()
	swissRef := NewSwissInt64Agg(1024, g.trackMM)
	if len(sel) == 0 && keyNulls == nil && valNulls == nil {
		swissRef.AddInt64Batch(keys, vals, nil)
	} else {
		var sel32 []uint32
		if len(sel) > 0 {
			sel32 = make([]uint32, len(sel))
			for i, r := range sel {
				sel32[i] = uint32(r)
			}
		}
		swissRef.AddInt64BatchNullable(keys, vals, keyNulls, valNulls, sel32)
	}
	if g.Len() != swissRef.Len() {
		t.Fatalf("Len mismatch: got %d, want %d", g.Len(), swissRef.Len())
	}
	swissRef.ForEachInt64(func(k int64, want SwissAgg) {
		got, ok := g.LookupInt64(k)
		if !ok || got != want {
			t.Fatalf("key %d: got (%+v,%v), want (%+v,true)", k, got, ok, want)
		}
	})
	wantNull, wantNullOK := swissRef.LookupNull()
	gotNull, gotNullOK := g.LookupNull()
	if gotNullOK != wantNullOK || gotNull != wantNull {
		t.Fatalf("NULL group: got (%+v,%v), want (%+v,%v)", gotNull, gotNullOK, wantNull, wantNullOK)
	}
}

func TestAdaptiveGroupByZeroAllocWarm(t *testing.T) {
	const n = 8192
	denseKeys := make([]int64, n)
	sparseKeys := make([]int64, n)
	vals := make([]int64, n)
	for i := range n {
		denseKeys[i] = int64(i % 1024)
		sparseKeys[i] = int64((i * 97) % 16384)
		vals[i] = int64(i)
	}
	g := NewAdaptiveInt64GroupBy(2048, false)
	// Warm dense.
	g.AddInt64Batch(denseKeys, vals, nil)
	allocsDense := alloctest.PerRun(100, func() {
		g.Reset()
		g.AddInt64Batch(denseKeys, vals, nil)
	})
	if allocsDense != 0 {
		t.Fatalf("dense allocated %.2f allocs/run, want 0.00", allocsDense)
	}
	// Warm promoted sparse (first run allocates Swiss slab once; subsequent runs must be 0 B/0).
	g.Reset()
	g.AddInt64Batch(sparseKeys, vals, nil)
	if g.Mode() != AdaptiveGroupModeSwiss {
		t.Fatalf("expected Swiss promotion for sparse keys")
	}
	allocsPromoted := alloctest.PerRun(100, func() {
		g.Reset()
		g.AddInt64Batch(sparseKeys, vals, nil)
	})
	if allocsPromoted != 0 {
		t.Fatalf("promoted sparse allocated %.2f allocs/run, want 0.00", allocsPromoted)
	}
}

var morselBenchSink uint64

func BenchmarkEddiesPredicateReorder(b *testing.B) {
	const morsels = 128
	const totalRows = morsels * VecVMVectorLen // 131,072 rows
	rng := rand.New(rand.NewPCG(101, 202))
	colHash := make([]int64, totalRows)
	colRange := make([]int64, totalRows)
	colDict := make([]uint32, totalRows)
	for i := range totalRows {
		colHash[i] = int64(rng.IntN(100000))
		colRange[i] = int64(rng.IntN(100))
		colDict[i] = uint32(rng.IntN(50)) // 2% pass
	}
	batch := &EddiesBatch{
		I64:  [][]int64{colHash, colRange},
		U32:  [][]uint32{colDict},
		Rows: totalRows,
	}
	badPreds := []EddiesPredicate{
		{Kind: EddiesPredI64HashMod, ColIdx: 0, Rounds: 16, Imm: 2, Imm2: 0},
		{Kind: EddiesPredI64Range, ColIdx: 1, Imm: 10, Imm2: 59},
		{Kind: EddiesPredDictEq, ColIdx: 0, Imm: 7},
	}
	optPreds := []EddiesPredicate{badPreds[2], badPreds[1], badPreds[0]}

	runBench := func(name string, ef *EddiesFilter) {
		b.Run(name, func(b *testing.B) {
			b.ResetTimer()
			for range b.N {
				ef.Reset()
				var matched uint64
				ef.EvalAllMorsels(batch, func(_ int, sel []uint16) {
					matched += uint64(len(sel))
				})
				morselBenchSink = matched
			}
			el := b.Elapsed().Seconds()
			b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
			b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
		})
	}
	runBench("StaticBadOrder", NewEddiesFilter(badPreds, 1<<30))
	runBench("AdaptiveEddies16", NewEddiesFilter(badPreds, EddiesReorderInterval))
	runBench("OracleOptimalOrder", NewEddiesFilter(optPreds, 1<<30))
}

func BenchmarkAdaptiveGroupBy(b *testing.B) {
	const totalRows = 1 << 16 // 65,536 rows
	rng := rand.New(rand.NewPCG(303, 404))
	vals := make([]int64, totalRows)
	dense256 := make([]int64, totalRows)
	dense2048 := make([]int64, totalRows)
	sparse64k := make([]int64, totalRows)
	skewed := make([]int64, totalRows)
	for i := range totalRows {
		vals[i] = int64(rng.IntN(1000))
		dense256[i] = int64(rng.IntN(256))
		dense2048[i] = int64(rng.IntN(2048))
		sparse64k[i] = int64(rng.IntN(65536))
		if rng.IntN(10) < 9 {
			skewed[i] = int64(rng.IntN(16)) // 90% hot keys
		} else {
			skewed[i] = int64(rng.IntN(100000)) // 10% sparse tail triggers promotion
		}
	}

	for _, tc := range []struct {
		name string
		keys []int64
	}{
		{"dense256", dense256},
		{"dense2048", dense2048},
		{"sparse65536", sparse64k},
		{"skewed100k", skewed},
	} {
		ag := NewAdaptiveInt64GroupBy(2048, false)
		sw := NewSwissInt64Agg(2048, false)
		// Pre-warm both so benchmarks measure steady-state execution.
		ag.AddInt64Batch(tc.keys, vals, nil)
		sw.AddInt64Batch(tc.keys, vals, nil)

		b.Run(tc.name+"/Adaptive", func(b *testing.B) {
			b.ResetTimer()
			for range b.N {
				ag.Reset()
				ag.AddInt64Batch(tc.keys, vals, nil)
				morselBenchSink = uint64(ag.Len())
			}
			el := b.Elapsed().Seconds()
			b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
			b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
		})
		b.Run(tc.name+"/SwissTable", func(b *testing.B) {
			b.ResetTimer()
			for range b.N {
				sw.Reset()
				sw.AddInt64Batch(tc.keys, vals, nil)
				morselBenchSink = uint64(sw.Len())
			}
			el := b.Elapsed().Seconds()
			b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
			b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
		})
	}
}
