package query

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

func buildVCS1TableStats(t testing.TB, tableID uint32, rows uint64, colNDV uint64, nullEvery int) storeio.VCS1StatsView {
	t.Helper()
	var b storeio.VCS1Builder
	b.Reset(uint64(tableID), rows)
	var col storeio.VCS1ColSpec
	col.Reset(1, storeio.VCS1KindInt64)
	for i := uint64(0); i < rows; i++ {
		if nullEvery > 0 && i%uint64(nullEvery) == 0 {
			col.AddNull()
		} else {
			col.AddInt64(int64(i % colNDV))
		}
	}
	b.Cols = append(b.Cols, col)
	raw, err := b.AppendInto(nil)
	if err != nil {
		t.Fatalf("AppendInto: %v", err)
	}
	var view storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(raw, &view); err != nil {
		t.Fatalf("OpenVCS1Into: %v", err)
	}
	return view
}

func countCrossJoins(p *PhysicalPlan) int {
	if p == nil {
		return 0
	}
	n := 0
	for i := 0; i < p.Len; i++ {
		if p.Nodes[i].Kind == PhysOpJoin && p.Nodes[i].Join == JoinNestedLoop {
			n++
		}
	}
	return n
}

func joinBuildCost(p *PhysicalPlan) float64 {
	if p == nil {
		return 0
	}
	return p.TotalCost
}

func TestCBODPScratchPointerFree(t *testing.T) {
	if hasPointerField(reflect.TypeOf(CBODPScratch{})) {
		t.Fatal("CBODPScratch must be strictly pointer-free (noscan)")
	}
}

func TestCBOJoinOrderDPSubAvoidsCrossProductAndGiantBuild(t *testing.T) {
	// Star / chain join where authored order [huge, tiny, medium, small] would
	// hit a cross-product between huge(0) and small(3) if not reordered.
	sHuge := buildVCS1TableStats(t, 1, 100_000, 10_000, 0)
	sMed := buildVCS1TableStats(t, 2, 5_000, 1_000, 0)
	sSmall := buildVCS1TableStats(t, 3, 500, 500, 0)
	sTiny := buildVCS1TableStats(t, 4, 20, 20, 0)

	caps := CBOStorageCaps{HasBSI1: true, HasCSBA: true, RowBytes: 128}
	in := CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &sHuge, Caps: caps},
			{TableID: 2, Stats: &sMed, Caps: caps},
			{TableID: 3, Stats: &sSmall, Caps: caps},
			{TableID: 4, Stats: &sTiny, Caps: caps},
		},
		Edges: []CBOJoinEdge{
			{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true},
			{Left: 1, Right: 2, LeftColID: 1, RightColID: 1, EquiJoin: true},
			{Left: 2, Right: 3, LeftColID: 1, RightColID: 1, EquiJoin: true},
		},
		Params: DefaultCBOCostParams(),
	}

	sc := NewCBODPScratch()
	plan, ok := OptimizeJoinOrder(in, sc)
	if !ok {
		t.Fatal("OptimizeJoinOrder failed")
	}
	if err := plan.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got := countCrossJoins(&plan); got != 0 {
		t.Fatalf("expected 0 cross/nested-loop joins on connected 4-table chain, got %d", got)
	}
	// Verify every join chooses the smaller input as its build side.
	for i := 0; i < plan.Len; i++ {
		n := &plan.Nodes[i]
		if n.Kind != PhysOpJoin {
			continue
		}
		lRows := plan.Nodes[n.Left].EstRows
		rRows := plan.Nodes[n.Right].EstRows
		buildRight := n.Flags&PhysFlagBuildRight != 0
		if buildRight && rRows > lRows*1.01 {
			t.Fatalf("join %d built on larger right side: l=%g r=%g", i, lRows, rRows)
		}
		if !buildRight && lRows > rRows*1.01 {
			t.Fatalf("join %d built on larger left side: l=%g r=%g", i, lRows, rRows)
		}
	}

	// Verify deterministic fingerprint across repeated runs.
	fp1 := plan.Fingerprint()
	plan2, ok2 := OptimizeJoinOrder(in, sc)
	if !ok2 || plan2.Fingerprint() != fp1 {
		t.Fatalf("non-deterministic plan fingerprint: %#x vs %#x", fp1, plan2.Fingerprint())
	}

	// Compare cost against naive left-deep order joining huge x tiny (cross-product).
	naiveCost := (100_000.0 * 20.0 * (in.Params.NestedLoopPair + 1.0))
	if joinBuildCost(&plan) >= naiveCost {
		t.Fatalf("CBO cost %g not strictly better than naive cross-product %g", joinBuildCost(&plan), naiveCost)
	}

	// Also verify null fraction affects edge selectivity.
	sWithNulls := buildVCS1TableStats(t, 5, 10_000, 1_000, 2) // 50% nulls
	sNoNulls := buildVCS1TableStats(t, 6, 10_000, 1_000, 0)
	pNull, okNull := OptimizeJoinOrder(CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{{TableID: 1, Stats: &sWithNulls}, {TableID: 2, Stats: &sNoNulls}},
		Edges:     []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true}},
		Params:    in.Params,
	}, sc)
	pClean, okClean := OptimizeJoinOrder(CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{{TableID: 1, Stats: &sNoNulls}, {TableID: 2, Stats: &sNoNulls}},
		Edges:     []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true}},
		Params:    in.Params,
	}, sc)
	if !okNull || !okClean || pNull.Nodes[pNull.Root].EstRows >= pClean.Nodes[pClean.Root].EstRows*0.6 {
		t.Fatalf("expected null fraction to lower join estimate: null=%g clean=%g", pNull.Nodes[pNull.Root].EstRows, pClean.Nodes[pClean.Root].EstRows)
	}
}

func TestCBOJoinOrderStarSixTablesAndGreedyTwelveTables(t *testing.T) {
	// 6-table star schema: fact table (0) connected to 5 dimension tables (1..5).
	const starN = 6
	rels := make([]CBOMultiWayRelation, starN)
	stats := make([]storeio.VCS1StatsView, starN)
	stats[0] = buildVCS1TableStats(t, 1, 50_000, 5_000, 0)
	rels[0] = CBOMultiWayRelation{TableID: 1, Stats: &stats[0], Caps: CBOStorageCaps{HasCSBA: true, RowBytes: 256}}
	var edges []CBOJoinEdge
	for i := 1; i < starN; i++ {
		stats[i] = buildVCS1TableStats(t, uint32(i+1), uint64(50*(1<<uint(i))), uint64(50*(1<<uint(i))), 0)
		rels[i] = CBOMultiWayRelation{
			TableID: uint32(i + 1),
			Stats:   &stats[i],
			Preds:   []CBOPredicate{{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(1)}},
			Caps:    CBOStorageCaps{HasBSI1: true, HasCSBA: true, RowBytes: 64},
		}
		edges = append(edges, CBOJoinEdge{Left: 0, Right: uint8(i), LeftColID: 1, RightColID: 1, EquiJoin: true})
	}
	sc := NewCBODPScratch()
	starPlan, ok := OptimizeJoinOrder(CBOJoinOrderInput{Relations: rels, Edges: edges, Params: DefaultCBOCostParams()}, sc)
	if !ok {
		t.Fatal("6-table star OptimizeJoinOrder failed")
	}
	if err := starPlan.Validate(); err != nil {
		t.Fatalf("star Validate: %v", err)
	}
	if starPlan.Len != 2*starN-1 {
		t.Fatalf("star node count = %d, want %d", starPlan.Len, 2*starN-1)
	}
	if got := countCrossJoins(&starPlan); got != 0 {
		t.Fatalf("star unexpected cross joins = %d", got)
	}
	var buf [512]byte
	exp := string(starPlan.AppendExplainInto(buf[:0]))
	if !strings.Contains(exp, "Join(") {
		t.Fatalf("unexpected explain: %s", exp)
	}

	// 12-table connected chain (> MaxCBODPRelations=10) exercises greedy fallback.
	const greedyN = 12
	gRels := make([]CBOMultiWayRelation, greedyN)
	gStats := make([]storeio.VCS1StatsView, greedyN)
	var gEdges []CBOJoinEdge
	for i := range greedyN {
		rows := uint64(100 * (i + 1))
		gStats[i] = buildVCS1TableStats(t, uint32(i+1), rows, rows, 0)
		gRels[i] = CBOMultiWayRelation{TableID: uint32(i + 1), Stats: &gStats[i], Caps: CBOStorageCaps{HasCSBA: true, RowBytes: 64}}
		if i > 0 {
			gEdges = append(gEdges, CBOJoinEdge{Left: uint8(i - 1), Right: uint8(i), LeftColID: 1, RightColID: 1, EquiJoin: true})
		}
	}
	gPlan, ok := OptimizeJoinOrder(CBOJoinOrderInput{Relations: gRels, Edges: gEdges, Params: DefaultCBOCostParams()}, sc)
	if !ok {
		t.Fatal("12-table greedy OptimizeJoinOrder failed")
	}
	if err := gPlan.Validate(); err != nil {
		t.Fatalf("greedy Validate: %v", err)
	}
	if gPlan.Len != 2*greedyN-1 {
		t.Fatalf("greedy node count = %d, want %d", gPlan.Len, 2*greedyN-1)
	}
	if got := countCrossJoins(&gPlan); got != 0 {
		t.Fatalf("greedy unexpected cross joins = %d", got)
	}
}

func TestCBOJoinOrderDisconnectedFallback(t *testing.T) {
	s1 := buildVCS1TableStats(t, 1, 1000, 1000, 0)
	s2 := buildVCS1TableStats(t, 2, 100, 100, 0)
	s3 := buildVCS1TableStats(t, 3, 50, 50, 0)
	caps := CBOStorageCaps{HasCSBA: true, RowBytes: 64}
	plan, ok := OptimizeJoinOrder(CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &s1, Caps: caps},
			{TableID: 2, Stats: &s2, Caps: caps},
			{TableID: 3, Stats: &s3, Caps: caps},
		},
		Edges: []CBOJoinEdge{
			{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true},
			// Relation 2 (TableID=3) is disconnected -> exactly 1 cross join at boundary.
		},
		Params: DefaultCBOCostParams(),
	}, NewCBODPScratch())
	if !ok {
		t.Fatal("disconnected OptimizeJoinOrder failed")
	}
	if err := plan.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got := countCrossJoins(&plan); got != 1 {
		t.Fatalf("disconnected cross joins = %d, want 1", got)
	}
}

func TestCBOOptimizeJoinsFromVCS1LiveStatement(t *testing.T) {
	var db store.Database
	big, err := db.CreateTable("big", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	mid, err := db.CreateTable("mid", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	tiny, err := db.CreateTable("tiny", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 200 {
		if _, err := big.Put(fmt.Appendf(nil, "b%d", i), []byte(fmt.Sprintf(`{"id":%d,"mid_id":%d}`, i, i%20))); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 20 {
		if _, err := mid.Put(fmt.Appendf(nil, "m%d", i), []byte(fmt.Sprintf(`{"id":%d,"tiny_id":%d}`, i, i%5))); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 5 {
		if _, err := tiny.Put(fmt.Appendf(nil, "t%d", i), []byte(fmt.Sprintf(`{"id":%d,"tag":"k%d"}`, i, i))); err != nil {
			t.Fatal(err)
		}
	}
	snap := db.Snapshot()

	sBig := buildVCS1TableStats(t, 1, 200, 20, 0)
	sMid := buildVCS1TableStats(t, 2, 20, 20, 0)
	sTiny := buildVCS1TableStats(t, 3, 5, 5, 0)

	const sqlText = `SELECT b.id, t.tag FROM big b INNER JOIN mid m ON b.mid_id = m.id INNER JOIN tiny t ON m.tiny_id = t.id ORDER BY b.id LIMIT 10`
	stmtNaive, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	defer stmtNaive.Release()
	stmtCBO, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	defer stmtCBO.Release()

	err = stmtCBO.OptimizeJoinsFromVCS1(func(table string) (*storeio.VCS1StatsView, func(uint32) string, bool, bool) {
		switch table {
		case "big":
			return &sBig, func(uint32) string { return "mid_id" }, false, true
		case "mid":
			return &sMid, func(uint32) string { return "id" }, false, true
		case "tiny":
			return &sTiny, func(uint32) string { return "id" }, false, true
		default:
			return nil, nil, false, false
		}
	})
	if err != nil {
		t.Fatalf("OptimizeJoinsFromVCS1: %v", err)
	}

	gotNaive := runQueryStrings(t, stmtNaive, snap, "big")
	gotCBO := runQueryStrings(t, stmtCBO, snap, "big")
	if len(gotNaive) != 10 || len(gotCBO) != 10 {
		t.Fatalf("unexpected row counts: naive=%d cbo=%d", len(gotNaive), len(gotCBO))
	}
	for i := range gotNaive {
		if gotNaive[i] != gotCBO[i] {
			t.Fatalf("row %d mismatch: naive=%q cbo=%q", i, gotNaive[i], gotCBO[i])
		}
	}
}

func TestCBOJoinOrderWarmZeroAllocs(t *testing.T) {
	stats := make([]storeio.VCS1StatsView, MaxCBODPRelations)
	rels := make([]CBOMultiWayRelation, MaxCBODPRelations)
	var edges []CBOJoinEdge
	for i := range MaxCBODPRelations {
		rows := uint64(100 * (i + 1))
		stats[i] = buildVCS1TableStats(t, uint32(i+1), rows, rows/2+1, 0)
		rels[i] = CBOMultiWayRelation{
			TableID: uint32(i + 1),
			Stats:   &stats[i],
			Caps:    CBOStorageCaps{HasBSI1: true, HasCSBA: true, RowBytes: 64},
		}
		if i > 0 {
			edges = append(edges, CBOJoinEdge{Left: uint8(i - 1), Right: uint8(i), LeftColID: 1, RightColID: 1, EquiJoin: true})
		}
	}
	sc := NewCBODPScratch()
	params := DefaultCBOCostParams()

	for _, n := range []int{3, 6, 10} {
		in := CBOJoinOrderInput{
			Relations: rels[:n],
			Edges:     edges[:n-1],
			NodeCount: 3,
			Params:    params,
		}
		// Warm up.
		if _, ok := OptimizeJoinOrder(in, sc); !ok {
			t.Fatalf("n=%d warmup failed", n)
		}
		allocs := alloctest.PerRun(50, func() {
			if _, ok := OptimizeJoinOrder(in, sc); !ok {
				panic("OptimizeJoinOrder failed")
			}
		})
		if allocs != 0 {
			t.Errorf("DPsub n=%d allocated %.2f allocs/run, want 0", n, allocs)
		}
	}

	// Verify pooled scratch reuse (skip under -race where sync.Pool drops entries).
	if !isRaceDetector() {
		in6 := CBOJoinOrderInput{Relations: rels[:6], Edges: edges[:5], NodeCount: 3, Params: params}
		p := AcquireCBODPScratch()
		_, _ = OptimizeJoinOrder(in6, p)
		p.Release()
		if allocs := alloctest.PerRun(50, func() {
			s := AcquireCBODPScratch()
			if _, ok := OptimizeJoinOrder(in6, s); !ok {
				s.Release()
				panic("OptimizeJoinOrder failed")
			}
			s.Release()
		}); allocs != 0 {
			t.Errorf("pooled DPsub n=6 allocated %.2f allocs/run, want 0", allocs)
		}
	}
}

func BenchmarkCBOJoinOrderDPSub(b *testing.B) {
	stats := make([]storeio.VCS1StatsView, 12)
	rels := make([]CBOMultiWayRelation, 12)
	var edges []CBOJoinEdge
	for i := range 12 {
		rows := uint64(500 * (i + 1))
		stats[i] = buildVCS1TableStats(b, uint32(i+1), rows, rows/2+1, 0)
		rels[i] = CBOMultiWayRelation{
			TableID: uint32(i + 1),
			Stats:   &stats[i],
			Caps:    CBOStorageCaps{HasBSI1: true, HasCSBA: true, RowBytes: 64},
		}
		if i > 0 {
			edges = append(edges, CBOJoinEdge{Left: uint8(i - 1), Right: uint8(i), LeftColID: 1, RightColID: 1, EquiJoin: true})
		}
	}
	sc := NewCBODPScratch()
	params := DefaultCBOCostParams()

	for _, n := range []int{3, 6, 10, 12} {
		name := fmt.Sprintf("n=%d", n)
		if n > MaxCBODPRelations {
			name = fmt.Sprintf("greedy_n=%d", n)
		}
		in := CBOJoinOrderInput{Relations: rels[:n], Edges: edges[:n-1], NodeCount: 3, Params: params}
		_, _ = OptimizeJoinOrder(in, sc)
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, ok := OptimizeJoinOrder(in, sc); !ok {
					b.Fatal("OptimizeJoinOrder failed")
				}
			}
		})
	}
}

func TestOptimizeJoinOrderLEOFedbackAndSafeBound(t *testing.T) {
	// 1. SafeBound skew guard raises naive underestimate to provable upper bound.
	skewedDeg := make([]uint64, 50)
	skewedDeg[0] = 5_000 // heavy hitter
	for i := 1; i < len(skewedDeg); i++ {
		skewedDeg[i] = 1
	}
	sbL := BuildSafeBoundFromDegrees(skewedDeg)
	sbR := BuildSafeBoundFromDegrees(skewedDeg)
	naive := float64(EstimateNaiveIndependence(sbL, sbR))
	wantBound := float64(EstimateBinaryJoinBound(sbL, sbR))
	got := planner.CBOApplySafeBound(naive, &sbL, &sbR)
	if got != wantBound || got <= naive {
		t.Fatalf("SafeBound skew guard: got=%.0f want=%.0f (naive=%.0f)", got, wantBound, naive)
	}

	// Verify DPsub with SafeBound picks valid plan and allocates 0 B/0 warm.
	rels := []CBOMultiWayRelation{
		{TableID: 1, Caps: CBOStorageCaps{RowBytes: 64}},
		{TableID: 2, Caps: CBOStorageCaps{RowBytes: 64}},
	}
	edges := []CBOJoinEdge{
		{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true, LeftSafeBound: &sbL, RightSafeBound: &sbR},
	}
	sc := NewCBODPScratch()
	inSB := CBOJoinOrderInput{Relations: rels, Edges: edges, Params: DefaultCBOCostParams()}
	planSB, ok := OptimizeJoinOrder(inSB, sc)
	if !ok || planSB.Root < 0 {
		t.Fatal("OptimizeJoinOrder with SafeBound failed")
	}
	if allocs := alloctest.PerRun(50, func() {
		_, _ = OptimizeJoinOrder(inSB, sc)
	}); allocs != 0 {
		t.Fatalf("OptimizeJoinOrder (SafeBound) allocs = %.2f, want 0.00", allocs)
	}

	// 2. LEO runtime feedback scales DPsub join cardinality and allocates 0 B/0 warm.
	leo := NewLEOFeedbackTable(DefaultLEOConfig())
	inNoLEO := CBOJoinOrderInput{
		Relations: rels,
		Edges:     []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true}},
		Params:    DefaultCBOCostParams(),
	}
	basePlan, ok := OptimizeJoinOrder(inNoLEO, sc)
	if !ok {
		t.Fatal("base OptimizeJoinOrder failed")
	}
	baseRows := basePlan.Node(basePlan.Root).EstRows
	// Record 10x larger actual cardinality at epoch 1.
	leo.RecordJoinFeedback(0b11, 0b01, 0b10, 0xabcd, 1, baseRows, uint64(baseRows*10))
	inLEO := inNoLEO
	inLEO.LEO = leo
	inLEO.TableEpochs = []uint64{1, 1}
	inLEO.JoinGraphKey = 0xabcd
	leoPlan, ok := OptimizeJoinOrder(inLEO, sc)
	if !ok {
		t.Fatal("LEO OptimizeJoinOrder failed")
	}
	leoRows := leoPlan.Node(leoPlan.Root).EstRows
	if leoRows <= baseRows*1.5 {
		t.Fatalf("expected LEO feedback to raise est rows above base: got %.1f vs base %.1f", leoRows, baseRows)
	}
	if allocs := alloctest.PerRun(50, func() {
		_, _ = OptimizeJoinOrder(inLEO, sc)
	}); allocs != 0 {
		t.Fatalf("OptimizeJoinOrder (LEO) allocs = %.2f, want 0.00", allocs)
	}
}

func BenchmarkOptimizeJoinOrderLEOSafeBound(b *testing.B) {
	deg := make([]uint64, 64)
	deg[0] = 4_000
	for i := 1; i < len(deg); i++ {
		deg[i] = 2
	}
	sb := BuildSafeBoundFromDegrees(deg)
	leo := NewLEOFeedbackTable(DefaultLEOConfig())
	leo.RecordJoinFeedback(0b11, 0b01, 0b10, 0x42, 1, 1000, 10000)

	rels := []CBOMultiWayRelation{
		{TableID: 1, Caps: CBOStorageCaps{RowBytes: 64}},
		{TableID: 2, Caps: CBOStorageCaps{RowBytes: 64}},
		{TableID: 3, Caps: CBOStorageCaps{RowBytes: 64}},
	}
	edges := []CBOJoinEdge{
		{Left: 0, Right: 1, LeftColID: 1, RightColID: 1, EquiJoin: true, LeftSafeBound: &sb, RightSafeBound: &sb},
		{Left: 1, Right: 2, LeftColID: 2, RightColID: 2, EquiJoin: true},
	}
	sc := NewCBODPScratch()
	in := CBOJoinOrderInput{
		Relations:    rels,
		Edges:        edges,
		Params:       DefaultCBOCostParams(),
		LEO:          leo,
		TableEpochs:  []uint64{1, 1, 1},
		JoinGraphKey: 0x42,
	}
	_, _ = OptimizeJoinOrder(in, sc)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, ok := OptimizeJoinOrder(in, sc); !ok {
			b.Fatal("OptimizeJoinOrder failed")
		}
	}
}
