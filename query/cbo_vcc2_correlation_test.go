package query

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestVCC2CBOCorrelationAccuracyAndMSTExtract(t *testing.T) {
	// 1. Perfect FD: country='US' (1%) AND currency='USD' (1%) -> true joint = 1%.
	// Naive independence predicts 0.01% (100x error); VCC2-CBO predicts 1.00% (1.00x error).
	edges := []CorrelationEdge{
		{ParentCol: 0, ChildCol: 1, Strength: 1.0, ParentCard: 100, ChildCard: 100, ResidualRate: 0.0},
		// Near-FD with 2% exceptions: country -> region.
		{ParentCol: 0, ChildCol: 2, Strength: 1.0, ParentCard: 100, ChildCard: 100, ResidualRate: 0.02},
		// Weak partial correlation: region -> tier.
		{ParentCol: 2, ChildCol: 3, Strength: 0.5, ParentCard: 100, ChildCard: 50, ResidualRate: 0.0},
		// Independent col 4.
	}
	g := NewCorrelationGraph(8, edges)
	preds := []CorrelationPred{
		{Col: 0, Selectivity: 0.01},
		{Col: 1, Selectivity: 0.01},
	}
	naive := NaiveIndependenceSelectivity(preds)
	est := EstimateJointSelectivity(g, preds)
	trueSel := 0.01
	naiveErr := trueSel / naive
	estErr := math.Max(trueSel/est, est/trueSel)
	if naiveErr < 50 {
		t.Fatalf("expected naive error >= 50x, got %.2fx", naiveErr)
	}
	if estErr >= 1.2 {
		t.Fatalf("expected VCC2-CBO error < 1.2x, got %.4fx (est=%.6f true=%.6f)", estErr, est, trueSel)
	}
	t.Logf("FD pair (country,currency): true=%.4f naive=%.6f (%.1fx err) vcc2=%.6f (%.3fx err)",
		trueSel, naive, naiveErr, est, estErr)

	// 2. Three-way correlated chain: country (0.005) ∧ currency (0.005) ∧ region (0.005, 2% miss).
	// Naive = 1.25e-7 (40,000x underestimate!); VCC2-CBO = 0.0049 (1.02x error!).
	preds3 := []CorrelationPred{
		{Col: 0, Selectivity: 0.005},
		{Col: 1, Selectivity: 0.005},
		{Col: 2, Selectivity: 0.005},
	}
	true3 := 0.0049
	naive3 := NaiveIndependenceSelectivity(preds3)
	est3 := EstimateJointSelectivity(g, preds3)
	if naive3 >= true3/1000 {
		t.Fatalf("expected naive3 >1000x underestimate, got %.3e", naive3)
	}
	if r := math.Max(true3/est3, est3/true3); r >= 1.2 {
		t.Fatalf("expected est3 within 1.2x, got %.4fx (est=%.6f)", r, est3)
	}
	t.Logf("3-way FD chain: true=%.4f naive=%.3e (%.0fx err) vcc2=%.6f (%.3fx err)",
		true3, naive3, true3/naive3, est3, math.Max(true3/est3, est3/true3))

	// 3. Monotonicity axiom: P(A ∧ B) <= min(P(A), P(B)).
	mono := EstimateJointSelectivity(g, []CorrelationPred{
		{Col: 0, Selectivity: 0.50},
		{Col: 1, Selectivity: 0.01},
	})
	if mono > 0.01+1e-12 {
		t.Fatalf("monotonicity violated: est=%.6f > min=0.01", mono)
	}

	// 4. Independent column multiplies normally.
	indep := EstimateJointSelectivity(g, []CorrelationPred{
		{Col: 0, Selectivity: 0.10},
		{Col: 4, Selectivity: 0.20},
	})
	if math.Abs(indep-0.02) > 1e-12 {
		t.Fatalf("independent pair got %.6f, want 0.02", indep)
	}

	// 5. Strength interpolation (0.5 between 0.10 and 1.00 -> 0.55).
	interp := EstimateJointSelectivity(g, []CorrelationPred{
		{Col: 2, Selectivity: 0.10},
		{Col: 3, Selectivity: 0.10},
	})
	wantInterp := 0.10 * (0.5*0.10 + 0.5*1.0)
	if math.Abs(interp-wantInterp) > 1e-12 {
		t.Fatalf("interpolated got %.6f, want %.6f", interp, wantInterp)
	}

	// 6. Multi-hop ancestor (col 0 -> col 2 -> col 3, skipping col 2).
	hop := EstimateJointSelectivity(g, []CorrelationPred{
		{Col: 0, Selectivity: 0.01},
		{Col: 3, Selectivity: 0.01},
	})
	// effStrength = 1.0 * 0.5 = 0.5, effKeep = 0.98 * 1.0 = 0.98.
	wantHop := 0.01 * (0.5*0.01 + 0.5*0.98)
	if math.Abs(hop-wantHop) > 1e-12 {
		t.Fatalf("multi-hop got %.6f, want %.6f", hop, wantHop)
	}

	// 7. ExtractCorrelationGraphFromMST directly from storeio.VCC2Plan.
	mst := &storeio.VCC2Plan{
		ColCount:   4,
		SampleRows: 4096,
		Edges: []storeio.VCC2EdgeDesc{
			{Col: 0, Parent: -1, IndepBytes: 8192, ActualBytes: 8192, SavedBytes: 0},
			{Col: 1, Parent: 0, IndepBytes: 8192, ActualBytes: 164, SavedBytes: 8028}, // 98% savings
			{Col: 2, Parent: 0, IndepBytes: 8192, ActualBytes: 4096, SavedBytes: 4096},
			{Col: 3, Parent: 2, IndepBytes: 8192, ActualBytes: 8192, SavedBytes: 0}, // ignored (no savings)
		},
	}
	extracted := ExtractCorrelationGraphFromMST(mst, []float64{100, 100, 50, 25}, nil)
	if extracted.EdgeCount() != 2 {
		t.Fatalf("extracted EdgeCount = %d, want 2", extracted.EdgeCount())
	}
	e1, ok := extracted.EdgeForChild(1)
	if !ok || e1.ParentCol != 0 || e1.Strength < 0.97 || e1.ResidualRate > 0.03 {
		t.Fatalf("unexpected extracted edge for col 1: %+v ok=%v", e1, ok)
	}
	// Cycle rejection check.
	cyc := NewCorrelationGraph(3, []CorrelationEdge{
		{ParentCol: 0, ChildCol: 1, Strength: 1},
		{ParentCol: 1, ChildCol: 2, Strength: 1},
		{ParentCol: 2, ChildCol: 0, Strength: 1},
	})
	if cyc.EdgeCount() != 2 {
		t.Fatalf("expected cycle edge rejected, got EdgeCount=%d", cyc.EdgeCount())
	}

	// 8. Strict warm 0.00 allocs/run.
	allocs := alloctest.PerRun(500, func() {
		if got := EstimateJointSelectivity(g, preds3); got <= 0 {
			t.Fatal("unexpected zero selectivity")
		}
	})
	if allocs != 0 {
		t.Fatalf("EstimateJointSelectivity warm allocs = %.2f, want 0", allocs)
	}
}

func TestAdaptiveMorselReoptAndZeroAllocs(t *testing.T) {
	const leftN = 65536
	const rightN = 4096

	// Low-selectivity dataset (1% hits) where planner overestimated 50% selectivity.
	leftSparse := make([]uint64, leftN)
	right := make([]uint64, rightN)
	for i := range rightN {
		right[i] = uint64(i*17 + 1)
	}
	for i := range leftN {
		if i%100 == 0 {
			leftSparse[i] = right[i%rightN]
		} else {
			leftSparse[i] = uint64(1_000_000 + i)
		}
	}

	var ex AdaptiveMorselExecutor
	var sc AdaptiveMorselScratch
	cfgSparse := AdaptiveMorselConfig{
		PilotRows:            4096,
		EstLeftCard:          leftN,
		EstRightCard:         rightN,
		EstSelectivity:       0.50, // badly overestimated
		SemiJoinSelThreshold: 0.05,
		MaxErrorRatio:        4.0,
	}
	st, err := ex.ExecuteJoin(leftSparse, right, cfgSparse, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if st.Strategy != StrategySemiJoinBitset || !st.Flipped {
		t.Fatalf("expected StrategySemiJoinBitset flip, got %+v", st)
	}
	wantSparse, err := ex.ExecuteJoinFixedStrategy(leftSparse, right, StrategyOriginal, 4096, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if st.TotalMatches != wantSparse {
		t.Fatalf("sparse parity mismatch: adaptive=%d want=%d", st.TotalMatches, wantSparse)
	}

	// Inverted cardinality dataset (high match rate where planner underestimated 0.5%).
	leftDense := make([]uint64, leftN)
	for i := range leftN {
		leftDense[i] = right[i%rightN]
	}
	cfgFlip := AdaptiveMorselConfig{
		PilotRows:            4096,
		EstLeftCard:          leftN,
		EstRightCard:         rightN,
		EstSelectivity:       0.005, // badly underestimated
		FlipRatioThreshold:   4.0,
		SemiJoinSelThreshold: 0.05,
	}
	stFlip, err := ex.ExecuteJoin(leftDense, right, cfgFlip, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if stFlip.Strategy != StrategyFlipBuildProbe || !stFlip.Flipped {
		t.Fatalf("expected StrategyFlipBuildProbe flip, got %+v", stFlip)
	}
	wantDense, err := ex.ExecuteJoinFixedStrategy(leftDense, right, StrategyOriginal, 4096, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if stFlip.TotalMatches != wantDense {
		t.Fatalf("flip parity mismatch: adaptive=%d want=%d", stFlip.TotalMatches, wantDense)
	}

	// Accurate estimate keeps StrategyOriginal.
	cfgOK := AdaptiveMorselConfig{
		PilotRows:            4096,
		EstLeftCard:          leftN,
		EstRightCard:         rightN,
		EstSelectivity:       1.0,
		FlipRatioThreshold:   4.0,
		SemiJoinSelThreshold: 0.05,
	}
	stOK, err := ex.ExecuteJoin(leftDense, right, cfgOK, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if stOK.Strategy != StrategyOriginal || stOK.Flipped {
		t.Fatalf("expected StrategyOriginal on accurate estimate, got %+v", stOK)
	}

	// Warm 0.00 allocs/run gates across both paths.
	allocsSparse := alloctest.PerRun(50, func() {
		res, err := ex.ExecuteJoin(leftSparse, right, cfgSparse, &sc)
		if err != nil || res.TotalMatches != wantSparse {
			t.Fatal("warm sparse failed")
		}
	})
	if allocsSparse != 0 {
		t.Fatalf("AdaptiveMorsel sparse warm allocs = %.2f, want 0", allocsSparse)
	}
	allocsFlip := alloctest.PerRun(50, func() {
		res, err := ex.ExecuteJoin(leftDense, right, cfgFlip, &sc)
		if err != nil || res.TotalMatches != wantDense {
			t.Fatal("warm flip failed")
		}
	})
	if allocsFlip != 0 {
		t.Fatalf("AdaptiveMorsel flip warm allocs = %.2f, want 0", allocsFlip)
	}
}

func BenchmarkAdaptiveMorselVsFixed(b *testing.B) {
	// Large right side (131,072 keys) with low-selectivity probes (0.5% hits,
	// 1M probe rows): bitset pre-filter stays L2-resident vs scattered hash probing.
	const leftN = 1_048_576
	const rightN = 131_072
	right := make([]uint64, rightN)
	for i := range rightN {
		right[i] = uint64(i)*2654435761 + 7
	}
	left := make([]uint64, leftN)
	for i := range leftN {
		if i%200 == 0 {
			left[i] = right[i%rightN]
		} else {
			left[i] = uint64(i)*0x9e3779b97f4a7c15 + 123
		}
	}
	var ex AdaptiveMorselExecutor
	var sc AdaptiveMorselScratch
	cfg := AdaptiveMorselConfig{
		PilotRows:            4096,
		EstLeftCard:          leftN,
		EstRightCard:         rightN,
		EstSelectivity:       0.50,
		SemiJoinSelThreshold: 0.05,
		MaxErrorRatio:        4.0,
	}
	// Warm scratch once.
	if _, err := ex.ExecuteJoin(left, right, cfg, &sc); err != nil {
		b.Fatal(err)
	}
	b.Run("adaptive_reopt", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			st, err := ex.ExecuteJoin(left, right, cfg, &sc)
			if err != nil || st.Strategy != StrategySemiJoinBitset {
				b.Fatalf("unexpected adaptive result: %+v err=%v", st, err)
			}
		}
	})
	b.Run("fixed_original_wrong_plan", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ex.ExecuteJoinFixedStrategy(left, right, StrategyOriginal, 4096, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
}
