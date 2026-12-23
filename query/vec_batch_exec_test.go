package query

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func makeVecExecTestBlocks(rows int, withNulls bool) ([]storeio.ColumnBlock, []int64, []int64, []int64, []int64) {
	rng := rand.New(rand.NewPCG(1234, 5678))
	keys := make([]int64, rows)
	a := make([]int64, rows)
	b := make([]int64, rows)
	c := make([]int64, rows)
	for i := range rows {
		keys[i] = int64(i % 16)
		a[i] = int64(1 + rng.IntN(500))
		b[i] = int64(1 + rng.IntN(200))
		c[i] = int64(rng.IntN(100))
	}
	blocks := []storeio.ColumnBlock{
		{Kind: storeio.ColumnBlockInts, Count: rows, Ints: keys},
		{Kind: storeio.ColumnBlockInts, Count: rows, Ints: a},
		{Kind: storeio.ColumnBlockInts, Count: rows, Ints: b},
		{Kind: storeio.ColumnBlockInts, Count: rows, Ints: c},
	}
	if withNulls {
		words := (rows + 63) >> 6
		na := make([]uint64, words)
		nb := make([]uint64, words)
		for i := range rows {
			if i%17 == 0 {
				na[i>>6] |= uint64(1) << uint(i&63)
			}
			if i%23 == 0 {
				nb[i>>6] |= uint64(1) << uint(i&63)
			}
		}
		blocks[1].Nulls = na
		blocks[2].Nulls = nb
	}
	return blocks, keys, a, b, c
}

func scalarEvalFilterSum(blocks []storeio.ColumnBlock, threshA, threshC int64) (int64, int) {
	rows := blocks[0].Count
	isNull := func(blk *storeio.ColumnBlock, r int) bool {
		return len(blk.Nulls) > 0 && (blk.Nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
	}
	var sum int64
	cnt := 0
	for r := range rows {
		if isNull(&blocks[1], r) || isNull(&blocks[2], r) || isNull(&blocks[3], r) {
			continue
		}
		va := blocks[1].Ints[r]
		vb := blocks[2].Ints[r]
		vc := blocks[3].Ints[r]
		if va > threshA && vc <= threshC {
			sum += va*vb - vc
			cnt++
		}
	}
	return sum, cnt
}

func TestVecBatchExecParityEdgesAndZeroAllocs(t *testing.T) {
	// Regs: 0=key, 1=a, 2=b, 3=c; temps: 4=a*b, 5=a*b-c.
	instrs := []VecInt64Instr{
		{Op: VecExprMul, Dst: 4, A: 1, B: 2},
		{Op: VecExprSub, Dst: 5, A: 4, B: 3},
	}
	preds := []VecInt64Pred{
		{Reg: 1, Op: VecCmpGT, Thresh: 100},
		{Reg: 3, Op: VecCmpLE, Thresh: 75},
	}
	var exec VecBatchExec

	for _, tc := range []struct {
		name      string
		rows      int
		withNulls bool
	}{
		{"empty", 0, false},
		{"single", 1, false},
		{"exact_1024", 1024, false},
		{"multi_chunk_nulls", 4099, true},
		{"large_16k_dense", 16384, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, _, _, _, _ := makeVecExecTestBlocks(tc.rows, tc.withNulls)
			wantSum, wantCnt := scalarEvalFilterSum(blocks, 100, 75)
			gotSum, gotCnt, ok := exec.EvalFilterSum(blocks, instrs, 5, preds)
			if !ok {
				t.Fatal("EvalFilterSum returned ok=false")
			}
			if gotSum != wantSum || gotCnt != wantCnt {
				t.Fatalf("got (sum=%d, cnt=%d), want (sum=%d, cnt=%d)", gotSum, gotCnt, wantSum, wantCnt)
			}
		})
	}

	// GROUP BY parity.
	blocks, keys, a, b, c := makeVecExecTestBlocks(4099, true)
	if !exec.EvalFilterGroupBySum(blocks, 0, instrs, 5, preds) {
		t.Fatal("EvalFilterGroupBySum failed")
	}
	wantSums := make(map[int64]int64)
	wantCnts := make(map[int64]uint64)
	for r := range len(keys) {
		na := blocks[1].Nulls[r>>6]&(uint64(1)<<uint(r&63)) != 0
		nb := blocks[2].Nulls[r>>6]&(uint64(1)<<uint(r&63)) != 0
		if na || nb {
			continue
		}
		if a[r] > 100 && c[r] <= 75 {
			wantSums[keys[r]] += a[r]*b[r] - c[r]
			wantCnts[keys[r]]++
		}
	}
	for k, ws := range wantSums {
		gs, gc, found := exec.Agg.Lookup(k)
		if !found || gs != ws || gc != wantCnts[k] {
			t.Fatalf("key=%d got (%d,%d,%v) want (%d,%d,true)", k, gs, gc, found, ws, wantCnts[k])
		}
	}

	// Div-by-zero & MinInt64/-1 safety.
	divBlocks := []storeio.ColumnBlock{
		{Kind: storeio.ColumnBlockInts, Count: 3, Ints: []int64{10, 20, math.MinInt64}},
		{Kind: storeio.ColumnBlockInts, Count: 3, Ints: []int64{2, 0, -1}},
	}
	divSum, divCnt, ok := exec.EvalFilterSum(divBlocks, []VecInt64Instr{{Op: VecExprDiv, Dst: 2, A: 0, B: 1}}, 2, nil)
	if !ok || divSum != 5 || divCnt != 1 {
		t.Fatalf("div safety: got (%d,%d,%v) want (5,1,true)", divSum, divCnt, ok)
	}

	// Fail-closed on unsupported non-int block kind.
	badBlocks := []storeio.ColumnBlock{{Kind: storeio.ColumnBlockJSON, Count: 4}}
	if _, _, ok := exec.EvalFilterSum(badBlocks, nil, 0, nil); ok {
		t.Fatal("expected fail-closed ok=false for ColumnBlockJSON")
	}

	// Zero-alloc gates warm.
	denseBlocks, _, _, _, _ := makeVecExecTestBlocks(16384, false)
	if a := testing.AllocsPerRun(50, func() {
		_, _, ok := exec.EvalFilterSum(denseBlocks, instrs, 5, preds)
		if !ok {
			t.Fatal("EvalFilterSum failed")
		}
	}); a != 0 {
		t.Fatalf("EvalFilterSum allocated %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		if !exec.EvalFilterGroupBySum(denseBlocks, 0, instrs, 5, preds) {
			t.Fatal("EvalFilterGroupBySum failed")
		}
	}); a != 0 {
		t.Fatalf("EvalFilterGroupBySum allocated %.2f allocs/run, want 0", a)
	}
}

func BenchmarkVecBatchExec(b *testing.B) {
	const rows = 65536
	blocks, _, _, _, _ := makeVecExecTestBlocks(rows, false)
	instrs := []VecInt64Instr{
		{Op: VecExprMul, Dst: 4, A: 1, B: 2},
		{Op: VecExprSub, Dst: 5, A: 4, B: 3},
	}
	preds := []VecInt64Pred{
		{Reg: 1, Op: VecCmpGT, Thresh: 100},
		{Reg: 3, Op: VecCmpLE, Thresh: 75},
	}
	var exec VecBatchExec

	b.Run("VecFilterSum_64k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s, c, ok := exec.EvalFilterSum(blocks, instrs, 5, preds)
			if !ok || c == 0 {
				b.Fatal(s, c, ok)
			}
		}
	})
	b.Run("ScalarFilterSum_64k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s, c := scalarEvalFilterSum(blocks, 100, 75)
			if c == 0 {
				b.Fatal(s, c)
			}
		}
	})
	b.Run("VecFilterGroupBySum_64k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !exec.EvalFilterGroupBySum(blocks, 0, instrs, 5, preds) {
				b.Fatal("failed")
			}
		}
	})
}
