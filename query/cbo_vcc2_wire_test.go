package query

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCBOWireVCC2CorrelationPreventsCollapseAndZeroAlloc(t *testing.T) {
	// Build a synthetic VCS1StatsView for 100,000 rows with 2 correlated columns
	// (e.g., city -> country, each with NDV=100 -> marginal 0.01).
	var b storeio.VCS1Builder
	b.Reset(1, 100000)
	for colID := range 2 {
		var col storeio.VCS1ColSpec
		col.Reset(uint32(colID), storeio.VCS1KindInt64)
		for i := range 100000 {
			col.AddInt64(int64(i % 100))
		}
		b.Cols = append(b.Cols, col)
	}
	raw, err := b.AppendInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	var sv storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(raw, &sv); err != nil {
		t.Fatal(err)
	}

	preds := []CBOPredicate{
		{ColID: 0, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(7), Hash: storeio.VCS1OrderKeyInt64(7)},
		{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42), Hash: storeio.VCS1OrderKeyInt64(42)},
	}
	corr := ExtractCorrelationGraphFromMST(&storeio.VCC2Plan{
		ColCount:   2,
		SampleRows: 4096,
		Edges: []storeio.VCC2EdgeDesc{
			{Col: 0, Parent: -1, IndepBytes: 1000, ActualBytes: 1000, SavedBytes: 0},
			{Col: 1, Parent: 0, IndepBytes: 1000, ActualBytes: 0, SavedBytes: 1000},
		},
	}, []float64{100, 100}, nil)

	// Single-table plan: without correlation -> ~0.01 * 0.01 = 0.0001 (~10 rows);
	// with perfect FD correlation -> ~0.01 (~1000 rows).
	indepPlan, ok := OptimizeJoinOrder(CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{{TableID: 1, Stats: &sv, Preds: preds}},
	}, nil)
	if !ok {
		t.Fatal("OptimizeJoinOrder single indep failed")
	}
	corrPlan, ok := OptimizeJoinOrder(CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{{TableID: 1, Stats: &sv, Preds: preds, Correlation: corr}},
	}, nil)
	if !ok {
		t.Fatal("OptimizeJoinOrder single corr failed")
	}
	indepEst := indepPlan.Nodes[indepPlan.Root].EstRows
	corrEst := corrPlan.Nodes[corrPlan.Root].EstRows
	s0 := CBOSelectivity(&sv, preds[0])
	s1 := CBOSelectivity(&sv, preds[1])
	minPredRows := 100000 * min(s0, s1)
	if math.Abs(corrEst-minPredRows) > 1.0 || corrEst < indepEst*50 {
		t.Fatalf("expected correlated EstRows≈%.1f (s0=%.5f s1=%.5f, >> indep=%.1f), got corr=%.1f indep=%.1f",
			minPredRows, s0, s1, indepEst, corrEst, indepEst)
	}

	// Multi-way DPsub join: correlation must keep estimated base rows ≈1000
	// and execute with 0 B/op, 0 allocs/op warm (both nil and non-nil Correlation).
	sc := NewCBODPScratch()
	inIndep := CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &sv, Preds: preds},
			{TableID: 2, Stats: &sv},
		},
		Edges: []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 0, RightColID: 0, EquiJoin: true}},
	}
	inCorr := CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &sv, Preds: preds, Correlation: corr},
			{TableID: 2, Stats: &sv},
		},
		Edges: []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 0, RightColID: 0, EquiJoin: true}},
	}
	pIndep, ok := OptimizeJoinOrder(inIndep, sc)
	if !ok {
		t.Fatal("OptimizeJoinOrder multi indep failed")
	}
	pCorr, ok := OptimizeJoinOrder(inCorr, sc)
	if !ok {
		t.Fatal("OptimizeJoinOrder multi corr failed")
	}
	if pCorr.Nodes[pCorr.Root].EstRows <= pIndep.Nodes[pIndep.Root].EstRows*50 {
		t.Fatalf("expected correlated join EstRows >> indep (corr=%.1f indep=%.1f)",
			pCorr.Nodes[pCorr.Root].EstRows, pIndep.Nodes[pIndep.Root].EstRows)
	}

	if a := alloctest.PerRun(200, func() {
		_, _ = OptimizeJoinOrder(inIndep, sc)
	}); a != 0 {
		t.Fatalf("warm OptimizeJoinOrder (nil Correlation) allocated %.2f allocs/run, want 0", a)
	}
	if a := alloctest.PerRun(200, func() {
		_, _ = OptimizeJoinOrder(inCorr, sc)
	}); a != 0 {
		t.Fatalf("warm OptimizeJoinOrder (with Correlation) allocated %.2f allocs/run, want 0", a)
	}
	t.Logf("CBO VCC2 wire: single indep=%.1f -> corr=%.1f | join indep=%.1f -> corr=%.1f | 0 allocs warm",
		indepEst, corrEst, pIndep.Nodes[pIndep.Root].EstRows, pCorr.Nodes[pCorr.Root].EstRows)
}
