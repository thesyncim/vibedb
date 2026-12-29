package query

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func makeNullBitmap(n int, every int) []uint64 {
	if every <= 0 {
		return nil
	}
	bm := make([]uint64, (n+63)>>6)
	for i := 0; i < n; i += every {
		bm[i>>6] |= uint64(1) << uint(i&63)
	}
	return bm
}

func bitIsSet(bm []uint64, i int) bool {
	return bm != nil && (bm[i>>6]>>(uint(i)&63))&1 != 0
}

func TestEddiesFilterParityAndReordering(t *testing.T) {
	const morsels = 128
	const totalRows = morsels * VecBatchSize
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
	//   pred 0: expensive HashMod, ~50% pass
	//   pred 1: medium Range, ~50% pass
	//   pred 2: cheap dict == 7, ~2% pass
	preds := []EddiesPredicate{
		{Kind: EddiesPredI64HashMod, ColIdx: 0, Rounds: 16, Imm: 2, Imm2: 0},
		{Kind: EddiesPredI64Range, ColIdx: 1, Imm: 10, Imm2: 59},
		{Kind: EddiesPredDictEq, ColIdx: 0, Imm: 7},
	}

	ef := NewEddiesFilter(preds, EddiesReorderInterval)
	out := make([]uint16, VecBatchSize)
	var sub EddiesBatch
	sub.I64 = make([][]int64, 2)
	sub.U32 = make([][]uint32, 1)

	for m := range morsels {
		off := m * VecBatchSize
		sub.I64[0] = colHash[off : off+VecBatchSize]
		sub.I64[1] = colRange[off : off+VecBatchSize]
		sub.U32[0] = colDict[off : off+VecBatchSize]
		sub.Rows = VecBatchSize
		gotLen := ef.EvalMorsel(&sub, out)

		var want []uint16
		for i := range VecBatchSize {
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
	const totalRows = 32 * VecBatchSize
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
	out := make([]uint16, VecBatchSize)
	sub := EddiesBatch{
		I64:  [][]int64{col0[:VecBatchSize], col1[:VecBatchSize]},
		U32:  [][]uint32{colDict[:VecBatchSize]},
		Rows: VecBatchSize,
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

var morselBenchSink uint64

func BenchmarkEddiesPredicateReorder(b *testing.B) {
	const morsels = 128
	const totalRows = morsels * VecBatchSize // 131,072 rows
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
