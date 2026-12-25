package query

import (
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/pipe"
)

func composedRaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

type starFixture struct {
	engine      *ComposedStarEngine
	regionLive  []bool
	tierLive    []bool
	channelLive []bool
	productLive []bool
	factKeys    [4][]uint32 // FK codes aligned 1:1 with fact rows
	factAmount  []int64
	factQty     []int64
	factAmtVal  []uint64 // validity bitmap for amount (NULL support)
	factQtyVal  []uint64 // validity bitmap for qty
	factGroup   []uint32
}

func buildFiveTableStar(t testing.TB, nFact, leafSize int, selective bool, withNulls bool) *starFixture {
	t.Helper()
	rng := rand.New(rand.NewPCG(0xF201A9, 0x20261223))

	// 4 dimension tables:
	//   dim_region (0..31), dim_tier (0..15), dim_channel (0..63), dim_product (0..255)
	const nReg, nTier, nChan, nProd = 32, 16, 64, 256
	regCodes := make([]uint32, nReg)
	tierCodes := make([]uint32, nTier)
	chanCodes := make([]uint32, nChan)
	prodCodes := make([]uint32, nProd)
	regLive := make([]bool, nReg)
	tierLive := make([]bool, nTier)
	chanLive := make([]bool, nChan)
	prodLive := make([]bool, nProd)

	makeMask := func(live []bool) []uint64 {
		m := make([]uint64, (len(live)+63)/64)
		for i, ok := range live {
			if ok {
				m[i>>6] |= uint64(1) << uint(i&63)
			}
		}
		return m
	}

	for i := range nReg {
		regCodes[i] = uint32(i)
		regLive[i] = !selective || i == 2 || i == 7
	}
	for i := range nTier {
		tierCodes[i] = uint32(i)
		tierLive[i] = !selective || i == 1 || i == 5
	}
	for i := range nChan {
		chanCodes[i] = uint32(i)
		chanLive[i] = !selective || i < 8
	}
	for i := range nProd {
		prodCodes[i] = uint32(i)
		prodLive[i] = !selective || i < 32
	}

	// Build skewed fact table so leaf pruning skips most cold leaves under selective filters.
	fReg := make([]uint32, nFact)
	fTier := make([]uint32, nFact)
	fChan := make([]uint32, nFact)
	fProd := make([]uint32, nFact)
	fAmt := make([]int64, nFact)
	fQty := make([]int64, nFact)
	fGroup := make([]uint32, nFact)

	var amtVal, qtyVal []uint64
	if withNulls {
		words := (nFact + 63) / 64
		amtVal = make([]uint64, words)
		qtyVal = make([]uint64, words)
	}

	hotCutoff := nFact / 20 // Cluster hot matching rows inside the first 5% of leaves.
	for i := range nFact {
		if selective && i < hotCutoff {
			fReg[i] = uint32(2)
			if i&1 == 0 {
				fReg[i] = 7
			}
			fTier[i] = uint32(1)
			if i%3 == 0 {
				fTier[i] = 5
			}
			fChan[i] = uint32(i % 8)
			fProd[i] = uint32(i % 32)
		} else {
			// Outside hot window, skew away from filtered region/product values.
			r := uint32(10 + rng.IntN(nReg-10))
			if !selective {
				r = uint32(rng.IntN(nReg))
			}
			fReg[i] = r
			fTier[i] = uint32(rng.IntN(nTier))
			fChan[i] = uint32(rng.IntN(nChan))
			fProd[i] = uint32(32 + rng.IntN(nProd-32))
			if !selective {
				fProd[i] = uint32(rng.IntN(nProd))
			}
		}
		fAmt[i] = int64(50 + rng.IntN(950))
		fQty[i] = int64(1 + rng.IntN(20))
		fGroup[i] = uint32(i % 16)
		if withNulls {
			if i%11 != 0 {
				amtVal[i>>6] |= uint64(1) << uint(i&63)
			}
			if i%13 != 0 {
				qtyVal[i>>6] |= uint64(1) << uint(i&63)
			}
		}
	}

	factRel := pipe.NewJoinRelation("fact_sales", leafSize, [][]uint32{fReg, fTier, fChan, fProd}, nil)
	dimReg := pipe.NewJoinRelation("dim_region", 64, [][]uint32{regCodes}, makeMask(regLive))
	dimTier := pipe.NewJoinRelation("dim_tier", 64, [][]uint32{tierCodes}, makeMask(tierLive))
	dimChan := pipe.NewJoinRelation("dim_channel", 64, [][]uint32{chanCodes}, makeMask(chanLive))
	dimProd := pipe.NewJoinRelation("dim_product", 64, [][]uint32{prodCodes}, makeMask(prodLive))

	tree := &pipe.JoinTree{
		Relations: []*pipe.JoinRelation{factRel, dimReg, dimTier, dimChan, dimProd},
		Edges: []pipe.JoinEdge{
			{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0},
			{Parent: 0, ParentCol: 1, Child: 2, ChildCol: 0},
			{Parent: 0, ParentCol: 2, Child: 3, ChildCol: 0},
			{Parent: 0, ParentCol: 3, Child: 4, ChildCol: 0},
		},
		Root: 0,
	}

	// Build VAC1 cube representing logical fact leaves (1000 leaves).
	cube, err := NewAlgebraicCubeIndex(1000)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := NewComposedStarEngine(cube, tree, 0, ComposedFactCols{
		Rows:       nFact,
		Cols:       [][]int64{fAmt, fQty},
		Valid:      [][]uint64{amtVal, qtyVal},
		GroupCodes: fGroup,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &starFixture{
		engine:      eng,
		regionLive:  regLive,
		tierLive:    tierLive,
		channelLive: chanLive,
		productLive: prodLive,
		factKeys:    [4][]uint32{fReg, fTier, fChan, fProd},
		factAmount:  fAmt,
		factQty:     fQty,
		factAmtVal:  amtVal,
		factQtyVal:  qtyVal,
		factGroup:   fGroup,
	}
}

func TestComposedStarOracleParityAllRootsAnd3VL(t *testing.T) {
	fx := buildFiveTableStar(t, 8192, 256, true, true)

	// Pipeline: WHERE dim joins AND amount > 300 AND qty >= 5, SUM(2*amount + 10).
	progAgg, err := CompileFusedProgram(FusedProgramSpec{
		NumCols:  2,
		PredA:    FusedPred{Col: 0, Op: FusedPredGt, Lo: 300},
		PredB:    FusedPred{Col: 1, Op: FusedPredGe, Lo: 5},
		Combiner: FusedCombAnd,
		ValCol:   0,
		Arith:    FusedArithExpr{Enabled: true, Mul: 2, Add: 10},
		Sink:     FusedSinkScalarAgg,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Pipeline: Top-10 DESC NULLS LAST, id ASC over same 3VL filter.
	order := DefaultRecencyOrder()
	progTopK, err := CompileFusedProgram(FusedProgramSpec{
		NumCols:   2,
		PredA:     FusedPred{Col: 0, Op: FusedPredGt, Lo: 300},
		PredB:     FusedPred{Col: 1, Op: FusedPredGe, Lo: 5},
		Combiner:  FusedCombAnd,
		ValCol:    0,
		Arith:     FusedArithExpr{Enabled: true, Mul: 2, Add: 10},
		Sink:      FusedSinkTopK,
		TopKLimit: 10,
		TopKOrder: order,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Brute-force SQL 3VL oracle.
	var wantCount, wantSum uint64
	var wantMin, wantMax int64
	var heap []FusedTopKRow
	better := func(a, b FusedTopKRow) bool {
		return order.Outranks(a.Value, a.Valid, uint64(a.RowID), b.Value, b.Valid, uint64(b.RowID))
	}
	for r := range len(fx.factAmount) {
		if !fx.regionLive[fx.factKeys[0][r]] ||
			!fx.tierLive[fx.factKeys[1][r]] ||
			!fx.channelLive[fx.factKeys[2][r]] ||
			!fx.productLive[fx.factKeys[3][r]] {
			continue
		}
		amtOK := fx.factAmtVal[r>>6]&(uint64(1)<<uint(r&63)) != 0
		qtyOK := fx.factQtyVal[r>>6]&(uint64(1)<<uint(r&63)) != 0
		if !amtOK || !qtyOK || fx.factAmount[r] <= 300 || fx.factQty[r] < 5 {
			continue
		}
		val := 2*fx.factAmount[r] + 10
		if wantCount == 0 {
			wantMin, wantMax = val, val
		} else {
			if val < wantMin {
				wantMin = val
			}
			if val > wantMax {
				wantMax = val
			}
		}
		wantCount++
		wantSum += uint64(val)
		heap, _ = TopKPush(heap, 10, FusedTopKRow{RowID: uint32(r), Valid: true, Value: val}, better)
	}
	wantTopK := TopKDrainInto(nil, heap, better)

	// Verify exact oracle parity for EVERY possible Yannakakis root (0..4)!
	var sc ComposedStarScratch
	for root := range 5 {
		resAgg, err := fx.engine.JoinFusedWithRoot(root, progAgg, &sc)
		if err != nil {
			t.Fatalf("root=%d agg err: %v", root, err)
		}
		if resAgg.Fused.Scalar.CountAll != wantCount ||
			uint64(resAgg.Fused.Scalar.Sum) != wantSum ||
			resAgg.Fused.Scalar.Min != wantMin ||
			resAgg.Fused.Scalar.Max != wantMax {
			t.Fatalf("root=%d agg mismatch: got=%+v want=(cnt=%d sum=%d min=%d max=%d)",
				root, resAgg.Fused.Scalar, wantCount, wantSum, wantMin, wantMax)
		}
		resTopK, err := fx.engine.JoinFusedWithRoot(root, progTopK, &sc)
		if err != nil {
			t.Fatalf("root=%d topk err: %v", root, err)
		}
		if !slices.Equal(resTopK.Fused.TopK, wantTopK) {
			t.Fatalf("root=%d topk mismatch:\ngot =%+v\nwant=%+v", root, resTopK.Fused.TopK, wantTopK)
		}
	}

	// Verify empty result when predicate matches 0 rows.
	progEmpty, err := CompileFusedProgram(FusedProgramSpec{
		NumCols: 2,
		PredA:   FusedPred{Col: 0, Op: FusedPredGt, Lo: 999999},
		ValCol:  0,
		Sink:    FusedSinkScalarAgg,
	})
	if err != nil {
		t.Fatal(err)
	}
	emptyRes, err := fx.engine.JoinFused(progEmpty, &sc)
	if err != nil || emptyRes.Fused.Scalar.CountAll != 0 {
		t.Fatalf("expected 0 matches on empty filter, got (%+v, %v)", emptyRes.Fused.Scalar, err)
	}
}

func TestComposedRangeCubeHTAPMutations(t *testing.T) {
	fx := buildFiveTableStar(t, 256, 64, false, false)
	// Simulate 100M+ logical rows across 10,000 leaves.
	const numLeaves = 10000
	cube, err := NewAlgebraicCubeIndex(numLeaves)
	if err != nil {
		t.Fatal(err)
	}
	for i := range numLeaves {
		if err := cube.SetLeaf(i, CubeLeafSummary{
			Count: 10000,
			Sum:   cubeI64To128(10000 * int64(i+1)),
			SumSq: CubeU192{Lo: 10000 * uint64(i+1) * uint64(i+1)},
			Min:   int64(i + 1),
			Max:   int64(i + 1),
		}); err != nil {
			t.Fatal(err)
		}
	}
	fx.engine.Cube = cube

	// Inline HTAP mutations: Insert, Update, Delete.
	if err := fx.engine.InsertFact(500, 9999); err != nil {
		t.Fatal(err)
	}
	// Updating Max upward (9999 -> 12345) keeps Min/Max exact inline (needRescan=false).
	if needRescan, err := fx.engine.UpdateFact(500, 9999, 12345); needRescan || err != nil {
		t.Fatalf("UpdateFact = (needRescan=%v, err=%v), want (false, nil)", needRescan, err)
	}
	sum, err := fx.engine.RangeCube(400, 600)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Count != 201*10000+1 || sum.Max != 12345 {
		t.Fatalf("unexpected RangeCube after insert+update: %+v", sum)
	}
	// Deleting the leaf's Max (12345) updates Count/Sum/SumSq inline and reports needRescan=true.
	if needRescan, err := fx.engine.DeleteFact(500, 12345); !needRescan || err != nil {
		t.Fatalf("DeleteFact = (needRescan=%v, err=%v), want (true, nil)", needRescan, err)
	}
	sumAfter, err := fx.engine.RangeCube(400, 600)
	if err != nil {
		t.Fatal(err)
	}
	if sumAfter.Count != 201*10000 {
		t.Fatalf("unexpected RangeCube count after delete: %+v", sumAfter)
	}
	// Deleting an interior value keeps Min/Max exact with needRescan=false.
	if err := fx.engine.InsertFact(500, 501); err != nil {
		t.Fatal(err)
	}
	if needRescan, err := fx.engine.UpdateFact(500, 501, 501); needRescan || err != nil {
		t.Fatalf("UpdateFact(no-op) = (%v,%v)", needRescan, err)
	}
	if err := fx.engine.Cube.SetLeaf(500, CubeLeafSummary{
		Count: 10000,
		Sum:   cubeI64To128(10000 * 501),
		SumSq: CubeU192{Lo: 10000 * 501 * 501},
		Min:   501,
		Max:   501,
	}); err != nil {
		t.Fatal(err)
	}
	sumRestored, err := fx.engine.RangeCube(400, 600)
	if err != nil {
		t.Fatal(err)
	}
	if sumRestored.Count != 201*10000 || sumRestored.Max != 601 {
		t.Fatalf("unexpected RangeCube after rescan restore: %+v", sumRestored)
	}
}

func TestComposedOLAPZeroAllocsWarm(t *testing.T) {
	if composedRaceEnabled() {
		t.Skip("alloc gates run without -race")
	}
	fx := buildFiveTableStar(t, 16384, 256, true, true)
	progAgg, err := CompileFusedProgram(FusedProgramSpec{
		NumCols:  2,
		PredA:    FusedPred{Col: 0, Op: FusedPredGt, Lo: 300},
		PredB:    FusedPred{Col: 1, Op: FusedPredGe, Lo: 5},
		Combiner: FusedCombAnd,
		ValCol:   0,
		Arith:    FusedArithExpr{Enabled: true, Mul: 2, Add: 10},
		Sink:     FusedSinkScalarAgg,
	})
	if err != nil {
		t.Fatal(err)
	}
	progTopK, err := CompileFusedProgram(FusedProgramSpec{
		NumCols:   2,
		PredA:     FusedPred{Col: 0, Op: FusedPredGt, Lo: 300},
		PredB:     FusedPred{Col: 1, Op: FusedPredGe, Lo: 5},
		Combiner:  FusedCombAnd,
		ValCol:    0,
		Sink:      FusedSinkTopK,
		TopKLimit: 10,
		TopKOrder: DefaultRecencyOrder(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var sc ComposedStarScratch

	// Warm up.
	_, _ = fx.engine.RangeCube(100, 900)
	if _, err := fx.engine.JoinFused(progAgg, &sc); err != nil {
		t.Fatal(err)
	}
	if _, err := fx.engine.JoinFused(progTopK, &sc); err != nil {
		t.Fatal(err)
	}

	if a := alloctest.PerRun(200, func() {
		if _, err := fx.engine.RangeCube(100, 900); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("RangeCube warm allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(100, func() {
		if _, err := fx.engine.JoinFused(progAgg, &sc); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("JoinFusedAgg warm allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(100, func() {
		if _, err := fx.engine.JoinFused(progTopK, &sc); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("JoinFusedTopK warm allocs=%.2f, want 0", a)
	}
}

func BenchmarkComposedStarHTAP100k(b *testing.B) {
	const nFact = 131072
	fx := buildFiveTableStar(b, nFact, 256, true, true)
	// Scale VAC1 cube to 10,000 leaves x 10,000 rows = 100M logical rows.
	cube, err := NewAlgebraicCubeIndex(10000)
	if err != nil {
		b.Fatal(err)
	}
	for i := range 10000 {
		_ = cube.SetLeaf(i, CubeLeafSummary{
			Count: 10000,
			Sum:   cubeI64To128(10000 * int64(i+1)),
			SumSq: CubeU192{Lo: 10000 * uint64(i+1) * uint64(i+1)},
			Min:   int64(i + 1),
			Max:   int64(i + 1),
		})
	}
	fx.engine.Cube = cube

	progAgg, err := CompileFusedProgram(FusedProgramSpec{
		NumCols:  2,
		PredA:    FusedPred{Col: 0, Op: FusedPredGt, Lo: 300},
		PredB:    FusedPred{Col: 1, Op: FusedPredGe, Lo: 5},
		Combiner: FusedCombAnd,
		ValCol:   0,
		Arith:    FusedArithExpr{Enabled: true, Mul: 2, Add: 10},
		Sink:     FusedSinkScalarAgg,
	})
	if err != nil {
		b.Fatal(err)
	}
	progTopK, err := CompileFusedProgram(FusedProgramSpec{
		NumCols:   2,
		PredA:     FusedPred{Col: 0, Op: FusedPredGt, Lo: 300},
		PredB:     FusedPred{Col: 1, Op: FusedPredGe, Lo: 5},
		Combiner:  FusedCombAnd,
		ValCol:    0,
		Arith:     FusedArithExpr{Enabled: true, Mul: 2, Add: 10},
		Sink:      FusedSinkTopK,
		TopKLimit: 10,
		TopKOrder: DefaultRecencyOrder(),
	})
	if err != nil {
		b.Fatal(err)
	}
	var sc ComposedStarScratch
	sample, err := fx.engine.JoinFused(progAgg, &sc)
	if err != nil {
		b.Fatal(err)
	}
	prunedPct := 100.0 * float64(sample.Reduce.LeavesPruned) / float64(max(sample.Reduce.LeavesTotal, 1))
	b.Logf("5-table star (%d fact rows): leaves=%d pruned=%d (%.1f%%) surviving=%d matched=%d",
		nFact, sample.Reduce.LeavesTotal, sample.Reduce.LeavesPruned, prunedPct,
		sample.SurvivingFactRows, sample.Fused.Scalar.CountAll)

	b.Run("RangeCube_100M", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := fx.engine.RangeCube(1000, 8999); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("JoinFusedAgg_root0_fact", func(b *testing.B) {
		_, _ = fx.engine.JoinFusedWithRoot(0, progAgg, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := fx.engine.JoinFusedWithRoot(0, progAgg, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("JoinFusedAgg_root4_dim_product", func(b *testing.B) {
		_, _ = fx.engine.JoinFusedWithRoot(4, progAgg, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := fx.engine.JoinFusedWithRoot(4, progAgg, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("JoinFusedTopK_root0_fact", func(b *testing.B) {
		_, _ = fx.engine.JoinFusedWithRoot(0, progTopK, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := fx.engine.JoinFusedWithRoot(0, progTopK, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
}
