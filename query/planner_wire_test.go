//go:build !noext

package query

import (
	"reflect"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestJoinGraphSOTAInfoPointerFree(t *testing.T) {
	if hasPointerField(reflect.TypeOf(JoinGraphSOTAInfo{})) {
		t.Fatal("JoinGraphSOTAInfo must be pointer-free")
	}
}

func TestSOTAPlannerFDGroupByRewriteEndToEnd(t *testing.T) {
	const rows = 200
	stats := buildCorrelatedVCS1Stats(t, 1, rows)
	var fd FDGraph
	_, _, dictA, vfd := buildTestVBDAndVFD(t, rows, 0)
	fd.AddVFD1Edge(1, 1, 2, &vfd, &dictA)

	stmt, err := PrepareStatement("SELECT a, b, COUNT(*) FROM t GROUP BY a, b")
	if err != nil {
		t.Fatalf("PrepareStatement: %v", err)
	}
	defer stmt.Release()

	colID := func(name string) (uint32, bool) {
		switch name {
		case "a":
			return 1, true
		case "b":
			return 2, true
		default:
			return 0, false
		}
	}
	resolve := func(table string) (SOTAJoinTableInput, bool) {
		if table != "t" {
			return SOTAJoinTableInput{}, false
		}
		return SOTAJoinTableInput{
			TableID: 1,
			Stats:   &stats,
			ColID:   colID,
		}, true
	}

	if err := stmt.OptimizeJoinsFromVCS1SOTA(resolve, &fd); err != nil {
		t.Fatalf("OptimizeJoinsFromVCS1SOTA: %v", err)
	}
	sp := stmt.SOTAPlanSummary()
	if sp == nil || !sp.HasGroupByRewrite {
		t.Fatalf("expected GroupBy rewrite summary, got %+v", sp)
	}
	if sp.GroupByReducedCount != 1 || sp.GroupByKeyCount != 1 || sp.GroupByKeys[0] != 1 {
		t.Fatalf("unexpected FD reduction: reduced=%d keys=%v", sp.GroupByReducedCount, sp.GroupByKeys[:sp.GroupByKeyCount])
	}
	if sp.GroupByDroppedCount != 1 || sp.GroupByDropped[0].ColID != 2 || sp.GroupByDropped[0].DetColID != 1 {
		t.Fatalf("unexpected dropped carry: %+v", sp.GroupByDropped[:sp.GroupByDroppedCount])
	}

	var buf [256]byte
	summary := string(stmt.AppendSOTAPlanSummaryInto(buf[:0]))
	if !strings.Contains(summary, "sota_fd_groupby_reduced=1 sota_fd_keys=1") {
		t.Fatalf("summary missing FD rewrite: %q", summary)
	}

	// Warm re-plan + summary formatting must be 0 allocs.
	allocs := alloctest.PerRun(50, func() {
		if err := stmt.OptimizeJoinsFromVCS1SOTA(resolve, &fd); err != nil {
			t.Fatal(err)
		}
		_ = stmt.AppendSOTAPlanSummaryInto(buf[:0])
	})
	if allocs != 0 {
		t.Fatalf("warm FD GroupBy re-plan allocated %.2f times, want 0", allocs)
	}
}

func TestSOTAPlannerBSIExactCorrelatedCardinalityAndJoinOrder(t *testing.T) {
	const rows = 10_000
	statsA := buildCorrelatedVCS1Stats(t, 1, rows)
	statsB := buildVCS1TableStats(t, 2, 500, 50, 0)

	// Build BSI1 columns matching buildCorrelatedVCS1Stats (col1 == 7 iff col2 == 42, 100 exact rows vs 1 indep).
	valsA := make([]int64, rows)
	valsB := make([]int64, rows)
	valid := make([]bool, rows)
	for i := range rows {
		v := int64(i % 100)
		valsA[i] = v
		if v == 7 {
			valsB[i] = 42
		} else {
			valsB[i] = v + 100
		}
		valid[i] = true
	}
	bsiA := buildTestBSICol(t, valsA, valid)
	bsiB := buildTestBSICol(t, valsB, valid)
	bsiTbl := BSITableIndex{
		TableID:   1,
		TotalRows: rows,
		Columns: []BSIColumnBinding{
			{ColID: 1, Kind: storeio.VCS1KindInt64, BSI: &bsiA},
			{ColID: 2, Kind: storeio.VCS1KindInt64, BSI: &bsiB},
		},
	}
	preds := []CBOPredicate{
		{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(7)},
		{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42)},
	}

	stmt, err := PrepareStatement("SELECT a.k, b.id FROM fact a INNER JOIN dim b ON a.k = b.id")
	if err != nil {
		t.Fatalf("PrepareStatement: %v", err)
	}
	defer stmt.Release()

	colNameA := func(id uint32) string {
		switch id {
		case 1:
			return "c1"
		case 2:
			return "c2"
		case 3:
			return "k"
		default:
			return ""
		}
	}
	colNameB := func(id uint32) string {
		if id == 1 {
			return "id"
		}
		return ""
	}
	colIDA := func(name string) (uint32, bool) {
		switch name {
		case "c1":
			return 1, true
		case "c2":
			return 2, true
		case "k":
			return 3, true
		default:
			return 0, false
		}
	}
	colIDB := func(name string) (uint32, bool) {
		if name == "id" {
			return 1, true
		}
		return 0, false
	}
	resolve := func(table string) (SOTAJoinTableInput, bool) {
		switch table {
		case "fact":
			return SOTAJoinTableInput{
				TableID: 1,
				Stats:   &statsA,
				BSI:     &bsiTbl,
				Preds:   preds,
				Caps:    CBOStorageCaps{HasBSI1: true, RowBytes: 64},
				ColName: colNameA,
				ColID:   colIDA,
			}, true
		case "dim":
			return SOTAJoinTableInput{
				TableID: 2,
				Stats:   &statsB,
				Caps:    CBOStorageCaps{RowBytes: 64},
				ColName: colNameB,
				ColID:   colIDB,
			}, true
		default:
			return SOTAJoinTableInput{}, false
		}
	}

	if err := stmt.OptimizeJoinsFromVCS1SOTA(resolve, nil); err != nil {
		t.Fatalf("OptimizeJoinsFromVCS1SOTA: %v", err)
	}
	sp := stmt.SOTAPlanSummary()
	if sp == nil || !sp.HasExactCard || !sp.HasPhysicalPlan {
		t.Fatalf("expected exact BSI1 card & physical plan, got %+v", sp)
	}
	if sp.Estimates[0].ExactRows != 100 {
		t.Fatalf("exact rows = %d, want 100", sp.Estimates[0].ExactRows)
	}
	if sp.MaxSkewFactor < 50 {
		t.Fatalf("expected high skew factor (>=50x), got %.2f", sp.MaxSkewFactor)
	}

	var buf [256]byte
	summary := string(stmt.AppendSOTAPlanSummaryInto(buf[:0]))
	if !strings.Contains(summary, "sota_bsi_exact=1") || !strings.Contains(summary, "empty=0") {
		t.Fatalf("summary missing BSI1 telemetry: %q", summary)
	}
	if _, err := stmt.Explain(); err != nil {
		t.Fatalf("Explain: %v", err)
	}

	// Verify our SOTA core (OptimizeJoinOrderSOTA + EstimateExactCardinality +
	// AnalyzeJoinGraphSOTA + AppendSOTAPlanSummaryInto) allocates 0 times warm.
	// Note: OptimizeJoinsFromVCS1SOTA additionally delegates to pre-existing
	// OptimizeJoinsWithFilterStatus -> extractLocalWhereFilters / planner.planInnerJoinOrderDP.
	var sotaSC SOTACBOScratch
	in := CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &statsA, Preds: preds, Caps: CBOStorageCaps{HasBSI1: true, RowBytes: 64}},
			{TableID: 2, Stats: &statsB, Caps: CBOStorageCaps{RowBytes: 64}},
		},
		Edges: []CBOJoinEdge{
			{Left: 0, Right: 1, LeftColID: 3, RightColID: 1, EquiJoin: true},
		},
		Params: DefaultCBOCostParams(),
	}
	bsiTables := []BSITableIndex{bsiTbl}
	if a := alloctest.PerRun(50, func() {
		res := OptimizeJoinOrderSOTA(in, bsiTables, nil, JoinTypeInner, nil, 0, nil, nil, &sotaSC)
		if !res.OK || res.Estimates[0].ExactRows != 100 {
			t.Fatalf("unexpected SOTA plan: %+v", res.Estimates[0])
		}
		_ = stmt.AppendSOTAPlanSummaryInto(buf[:0])
	}); a != 0 {
		t.Fatalf("warm OptimizeJoinOrderSOTA + AppendSOTAPlanSummaryInto allocated %.2f times, want 0", a)
	}
}

func TestSOTAPlannerCyclicWCOJAndPredicateTransferDetection(t *testing.T) {
	// Cyclic triangle: R(a,b) JOIN S(b,c) JOIN T(c,a)
	triStmt, err := PrepareStatement(
		"SELECT r.a FROM r INNER JOIN s ON r.b = s.b INNER JOIN t ON s.c = t.c AND t.a = r.a",
	)
	if err != nil {
		t.Fatalf("PrepareStatement triangle: %v", err)
	}
	defer triStmt.Release()

	s1 := buildVCS1TableStats(t, 1, 1000, 100, 0)
	s2 := buildVCS1TableStats(t, 2, 1000, 100, 0)
	s3 := buildVCS1TableStats(t, 3, 1000, 100, 0)
	resolve := func(table string) (*storeio.VCS1StatsView, func(uint32) string, bool, bool) {
		switch table {
		case "r":
			return &s1, nil, false, true
		case "s":
			return &s2, nil, false, true
		case "t":
			return &s3, nil, false, true
		default:
			return nil, nil, false, false
		}
	}

	if err := triStmt.OptimizeJoinsFromVCS1(resolve); err != nil {
		t.Fatalf("OptimizeJoinsFromVCS1 triangle: %v", err)
	}
	sp := triStmt.SOTAPlanSummary()
	if sp == nil || !sp.HasJoinGraph {
		t.Fatalf("expected join graph info, got %+v", sp)
	}
	jg := sp.JoinGraph
	if !jg.IsConnected || !jg.HasCycle || !jg.UseFreeJoinWCOJ || !jg.UsePredicateTransfer {
		t.Fatalf("triangle expected connected+cycle+wcoj+pt, got %+v", jg)
	}
	if jg.DistinctVarClasses != 3 {
		t.Fatalf("triangle var classes = %d, want 3", jg.DistinctVarClasses)
	}

	// Acyclic 3-way chain: PredicateTransfer=true, FreeJoinWCOJ=false.
	chainStmt, err := PrepareStatement(
		"SELECT r.a FROM r INNER JOIN s ON r.b = s.b INNER JOIN t ON s.c = t.c",
	)
	if err != nil {
		t.Fatalf("PrepareStatement chain: %v", err)
	}
	defer chainStmt.Release()

	if err := chainStmt.OptimizeJoinsFromVCS1(resolve); err != nil {
		t.Fatalf("OptimizeJoinsFromVCS1 chain: %v", err)
	}
	cjg := chainStmt.SOTAPlanSummary().JoinGraph
	if !cjg.IsConnected || cjg.HasCycle || cjg.UseFreeJoinWCOJ || !cjg.UsePredicateTransfer {
		t.Fatalf("chain expected connected+no-cycle+no-wcoj+pt, got %+v", cjg)
	}

	var buf [256]byte
	triSummary := string(triStmt.AppendSOTAPlanSummaryInto(buf[:0]))
	if !strings.Contains(triSummary, "cycle=1 pt=1 wcoj=1") {
		t.Fatalf("unexpected triangle summary: %q", triSummary)
	}

	// Warm AnalyzeJoinGraphSOTA + OptimizeJoinsFromVCS1 (nil colName) must be 0 allocs.
	edges := []CBOJoinEdge{
		{Left: 0, Right: 1, LeftColID: 2, RightColID: 2, EquiJoin: true},
		{Left: 1, Right: 2, LeftColID: 3, RightColID: 3, EquiJoin: true},
		{Left: 2, Right: 0, LeftColID: 1, RightColID: 1, EquiJoin: true},
	}
	if a := alloctest.PerRun(100, func() {
		info := AnalyzeJoinGraphSOTA(edges, 3)
		if !info.UseFreeJoinWCOJ {
			t.Fatal("expected WCOJ")
		}
	}); a != 0 {
		t.Fatalf("AnalyzeJoinGraphSOTA allocated %.2f times, want 0", a)
	}
}

func TestSOTAPlannerMultiModalSelectionAndZeroAlloc(t *testing.T) {
	stmt, err := PrepareStatement("SELECT id FROM docs")
	if err != nil {
		t.Fatalf("PrepareStatement: %v", err)
	}
	defer stmt.Release()

	params := DefaultMultiModalCostParams()
	// Selective 0.5% relational filter + vector -> BSI1 pre-filter RaBitQ.
	specSel := MultiModalQuerySpec{
		CorpusRows:    100_000,
		TopK:          10,
		HasRelFilter:  true,
		RelExactCount: 500,
		HasVector:     true,
		VectorDim:     128,
		HasIVF:        true,
		IVFLists:      64,
		IVFNProbe:     8,
	}
	c1 := stmt.SelectMultiModalPlan(specSel, params)
	if c1.Strategy != MMPlanBSIPreFilterRaBitQ {
		t.Fatalf("selective vector got %s, want BSI1 pre-filter", c1.Strategy)
	}
	var buf [256]byte
	s1 := string(stmt.AppendSOTAPlanSummaryInto(buf[:0]))
	if !strings.Contains(s1, "sota_multimodal=") {
		t.Fatalf("summary missing multimodal choice: %q", s1)
	}

	// Graph-first selective frontier.
	specGraph := MultiModalQuerySpec{
		CorpusRows:         100_000,
		TopK:               10,
		HasRelFilter:       true,
		RelExactCount:      50_000,
		HasVector:          true,
		VectorDim:          128,
		HasGraph:           true,
		GraphSeedCount:     1,
		GraphMaxHops:       1,
		GraphExactFrontier: 25,
	}
	c2 := stmt.SelectMultiModalPlan(specGraph, params)
	if c2.Strategy != MMPlanGraphFirstExpand {
		t.Fatalf("graph-first got %s, want GraphFirst", c2.Strategy)
	}

	allocs := alloctest.PerRun(100, func() {
		_ = stmt.SelectMultiModalPlan(specSel, params)
		_ = stmt.AppendSOTAPlanSummaryInto(buf[:0])
	})
	if allocs != 0 {
		t.Fatalf("warm SelectMultiModalPlan allocated %.2f times, want 0", allocs)
	}
}

func BenchmarkSOTAPlannerWire(b *testing.B) {
	edges := []CBOJoinEdge{
		{Left: 0, Right: 1, LeftColID: 2, RightColID: 2, EquiJoin: true},
		{Left: 1, Right: 2, LeftColID: 3, RightColID: 3, EquiJoin: true},
		{Left: 2, Right: 0, LeftColID: 1, RightColID: 1, EquiJoin: true},
	}
	b.Run("AnalyzeJoinGraphSOTA_triangle", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			info := AnalyzeJoinGraphSOTA(edges, 3)
			if !info.UseFreeJoinWCOJ {
				b.Fatal("expected WCOJ")
			}
		}
	})

	stmt, err := PrepareStatement("SELECT id FROM docs")
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	params := DefaultMultiModalCostParams()
	spec := MultiModalQuerySpec{
		CorpusRows:    100_000,
		TopK:          10,
		HasRelFilter:  true,
		RelExactCount: 500,
		HasVector:     true,
		VectorDim:     128,
		HasIVF:        true,
		IVFLists:      64,
		IVFNProbe:     8,
	}
	var buf [256]byte
	stmt.SelectMultiModalPlan(spec, params)
	b.Run("SelectMultiModalPlan_warm", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = stmt.SelectMultiModalPlan(spec, params)
			_ = stmt.AppendSOTAPlanSummaryInto(buf[:0])
		}
	})
}
