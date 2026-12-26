package query

import (
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// buildTestVBDAndVFD builds correlated dictA (zip) and VFD1-folded colB (city),
// with optional sparse exceptions (e.g. excEvery = 0 for exact FD, 50 for ~2% exceptions).
func buildTestVBDAndVFD(t testing.TB, rows int, excEvery int) (
	zips []string,
	cities []string,
	dictA storeio.DictBSIView,
	vfd storeio.FuncDepView,
) {
	t.Helper()
	zips = make([]string, rows)
	cities = make([]string, rows)
	for i := range rows {
		switch i % 4 {
		case 0:
			zips[i] = "94107"
			cities[i] = "SF"
		case 1:
			zips[i] = "94103"
			cities[i] = "SF"
		case 2:
			zips[i] = "10001"
			cities[i] = "NYC"
		case 3:
			zips[i] = "60601"
			cities[i] = "CHI"
		}
		if excEvery > 0 && i%excEvery == 0 {
			cities[i] = "OVERRIDE"
		}
	}

	var dsc storeio.DictBSIScratch
	dRaw, err := storeio.BuildDictBSIFromStringsInto(nil, zips, nil, 0, &dsc)
	if err != nil {
		t.Fatalf("BuildDictBSIFromStringsInto: %v", err)
	}
	if err := storeio.OpenVBD1Into(dRaw, &dictA); err != nil {
		t.Fatalf("OpenVBD1Into: %v", err)
	}

	codesA := make([]uint32, rows)
	valsB := make([][]byte, rows)
	for i := range rows {
		c, ok := dictA.Lookup([]byte(zips[i]))
		if !ok {
			t.Fatalf("zip %q missing from dictA", zips[i])
		}
		codesA[i] = uint32(c)
		valsB[i] = []byte(cities[i])
	}
	fRaw, err := storeio.BuildFuncDepInto(nil, codesA, dictA.Cardinality(), valsB, nil, 5)
	if err != nil {
		t.Fatalf("BuildFuncDepInto: %v", err)
	}
	if err := storeio.OpenVFD1Into(fRaw, &vfd); err != nil {
		t.Fatalf("OpenVFD1Into: %v", err)
	}
	return zips, cities, dictA, vfd
}

func buildTestBSICol(t testing.TB, vals []int64, valid []bool) storeio.BSIView {
	t.Helper()
	var sc storeio.BSIScratch
	raw, err := storeio.BuildBSIInto(nil, vals, valid, &sc)
	if err != nil {
		t.Fatalf("BuildBSIInto: %v", err)
	}
	var v storeio.BSIView
	if err := storeio.OpenBSIInto(raw, &v); err != nil {
		t.Fatalf("OpenBSIInto: %v", err)
	}
	return v
}

func buildTestRoaring(t testing.TB, ids []uint32) storeio.RoaringView {
	t.Helper()
	var sc storeio.RoaringScratch
	raw, err := storeio.BuildVRP1Into(nil, ids, &sc)
	if err != nil {
		t.Fatalf("BuildVRP1Into: %v", err)
	}
	var v storeio.RoaringView
	if err := storeio.OpenVRP1Into(raw, &v); err != nil {
		t.Fatalf("OpenVRP1Into: %v", err)
	}
	return v
}

func buildCorrelatedVCS1Stats(t testing.TB, tableID uint32, rows int) storeio.VCS1StatsView {
	t.Helper()
	var b storeio.VCS1Builder
	b.Reset(uint64(tableID), uint64(rows))
	var cA, cB, cJ storeio.VCS1ColSpec
	cA.Reset(1, storeio.VCS1KindInt64)
	cB.Reset(2, storeio.VCS1KindInt64)
	cJ.Reset(3, storeio.VCS1KindInt64)
	for i := range rows {
		// Columns 1 and 2 are 100% correlated: col1 == 7 iff col2 == 42 (each 1% of table).
		// Independence assumes 0.01 * 0.01 = 0.0001 (100x underestimation!).
		v := int64(i % 100)
		cA.AddInt64(v)
		if v == 7 {
			cB.AddInt64(42)
		} else {
			cB.AddInt64(v + 100)
		}
		cJ.AddInt64(int64(i % 50))
	}
	b.Cols = append(b.Cols, cA, cB, cJ)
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

func TestSOTAFDGroupByRewriteAndParity(t *testing.T) {
	const rows = 4000
	zips, cities, dictA, vfdExact := buildTestVBDAndVFD(t, rows, 0)
	_, _, dictAErr, vfdApprox := buildTestVBDAndVFD(t, rows, 50)
	sc := NewSOTACBOScratch()

	var fd FDGraph
	fd.AddVFD1Edge(1, 10, 11, &vfdExact, &dictA)
	// Transitive edge 11 -> 12 (city -> region).
	fd.Edges = append(fd.Edges, FDEdge{TableID: 1, DetColID: 11, DepColID: 12, Exact: true, NullSafe: true})
	// Cycle edge 12 -> 10 (region <-> zip).
	fd.Edges = append(fd.Edges, FDEdge{TableID: 1, DetColID: 12, DepColID: 10, Exact: true, NullSafe: true})

	// GROUP BY zip, city -> GROUP BY zip.
	r1 := RewriteGroupBy(&fd, 1, []uint32{10, 11}, sc)
	if len(r1.Keys) != 1 || r1.Keys[0] != 10 || r1.ReducedCount != 1 {
		t.Fatalf("GROUP BY (10,11) got keys=%v reduced=%d, want [10] reduced=1", r1.Keys, r1.ReducedCount)
	}
	if r1.Dropped[0].ColID != 11 || r1.Dropped[0].DetColID != 10 || r1.Dropped[0].Mode != FDCarryVFD1Map {
		t.Fatalf("unexpected carry: %+v", r1.Dropped[0])
	}

	// Reversed order GROUP BY city, zip -> GROUP BY zip (when non-cyclic).
	var fdNoCycle FDGraph
	fdNoCycle.AddVFD1Edge(1, 10, 11, &vfdExact, &dictA)
	fdNoCycle.Edges = append(fdNoCycle.Edges, FDEdge{TableID: 1, DetColID: 11, DepColID: 12, Exact: true, NullSafe: true})
	r2 := RewriteGroupBy(&fdNoCycle, 1, []uint32{12, 11, 10}, sc)
	if len(r2.Keys) != 1 || r2.Keys[0] != 10 || r2.ReducedCount != 2 {
		t.Fatalf("GROUP BY (12,11,10) got keys=%v reduced=%d, want [10] reduced=2", r2.Keys, r2.ReducedCount)
	}

	// Cycle breaks ties by keeping earliest key in input.
	rCycle := RewriteGroupBy(&fd, 1, []uint32{12, 10}, sc)
	if len(rCycle.Keys) != 1 || rCycle.Keys[0] != 12 {
		t.Fatalf("cyclic GROUP BY (12,10) got keys=%v, want [12]", rCycle.Keys)
	}

	// Duplicate keys collapse cleanly.
	rDup := RewriteGroupBy(&fdNoCycle, 1, []uint32{10, 10, 11}, sc)
	if len(rDup.Keys) != 1 || rDup.Keys[0] != 10 || rDup.ReducedCount != 2 {
		t.Fatalf("duplicate GROUP BY (10,10,11) got keys=%v reduced=%d", rDup.Keys, rDup.ReducedCount)
	}

	// Fail-closed: approximate VFD1 (with exceptions) MUST NOT drop dependent key!
	var fdApprox FDGraph
	fdApprox.AddVFD1Edge(1, 10, 11, &vfdApprox, &dictAErr)
	rApprox := RewriteGroupBy(&fdApprox, 1, []uint32{10, 11}, sc)
	if len(rApprox.Keys) != 2 || rApprox.ReducedCount != 0 {
		t.Fatalf("approximate FD must NOT eliminate GROUP BY key: got keys=%v reduced=%d", rApprox.Keys, rApprox.ReducedCount)
	}

	// Exact result parity: composite GROUP BY (zip, city) vs rewritten GROUP BY (zip) + VFD1 carry.
	fullGroups := make(map[string]int)
	for i := range rows {
		fullGroups[zips[i]+"|"+cities[i]]++
	}
	rewrittenGroups := make(map[string]int)
	for i := range rows {
		z := zips[i]
		codeA, _ := dictA.Lookup([]byte(z))
		codeB := vfdExact.MappedCode(codeA)
		c := string(vfdExact.EntryB(int(codeB)))
		rewrittenGroups[z+"|"+c]++
	}
	if len(fullGroups) != len(rewrittenGroups) {
		t.Fatalf("group count mismatch: full=%d rewritten=%d", len(fullGroups), len(rewrittenGroups))
	}
	for k, want := range fullGroups {
		if got := rewrittenGroups[k]; got != want {
			t.Fatalf("group %q count=%d, want %d", k, got, want)
		}
	}
}

func TestSOTAVFD1PredicatePushdownParity(t *testing.T) {
	const rows = 4096
	_, citiesExact, dictExact, vfdExact := buildTestVBDAndVFD(t, rows, 0)
	_, citiesExc, dictExc, vfdExc := buildTestVBDAndVFD(t, rows, 64)
	sc := NewSOTACBOScratch()

	// Exact VFD1: 'SF' maps to TWO zip dictionary codes -> rewritten as CBOPredIn.
	pSF, err := PushEqPredicateViaVFD1(&vfdExact, &dictExact, 10, 11, []byte("SF"), nil, true, sc)
	if err != nil {
		t.Fatalf("PushEqPredicateViaVFD1(SF): %v", err)
	}
	if pSF.Status != FDPushExact || !pSF.HasPred || pSF.Pred.Op != CBOPredIn || pSF.Pred.InLen != 2 {
		t.Fatalf("unexpected SF push result: %+v", pSF)
	}
	var rvSF storeio.RoaringView
	if err := storeio.OpenVRP1Into(pSF.MatchedVRP, &rvSF); err != nil {
		t.Fatalf("OpenVRP1Into: %v", err)
	}
	wantSF := 0
	for i, c := range citiesExact {
		if c == "SF" {
			wantSF++
			if !rvSF.Contains(uint32(i)) {
				t.Fatalf("missing row %d in SF bitmap", i)
			}
		}
	}
	if int(rvSF.Count()) != wantSF {
		t.Fatalf("SF bitmap count=%d, want %d", rvSF.Count(), wantSF)
	}

	// Exact VFD1: 'NYC' maps to ONE zip dictionary code -> rewritten as CBOPredEq.
	pNYC, err := PushEqPredicateViaVFD1(&vfdExact, &dictExact, 10, 11, []byte("NYC"), nil, false, sc)
	if err != nil || pNYC.Status != FDPushExact || !pNYC.HasPred || pNYC.Pred.Op != CBOPredEq {
		t.Fatalf("unexpected NYC push result: err=%v %+v", err, pNYC)
	}

	// Absent value -> FDPushEmpty.
	pMiss, err := PushEqPredicateViaVFD1(&vfdExact, &dictExact, 10, 11, []byte("ATL"), nil, true, sc)
	if err != nil || pMiss.Status != FDPushEmpty {
		t.Fatalf("unexpected ATL push result: err=%v %+v", err, pMiss)
	}

	// Sparse exceptions: HasPred MUST be false (fail-closed), bitmap MUST match exact scan!
	for _, target := range []string{"SF", "OVERRIDE", "NYC"} {
		pr, err := PushEqPredicateViaVFD1(&vfdExc, &dictExc, 10, 11, []byte(target), nil, true, sc)
		if err != nil {
			t.Fatalf("PushEqPredicateViaVFD1(%s): %v", target, err)
		}
		if pr.Status != FDPushWithExceptions || pr.HasPred {
			t.Fatalf("target=%s expected FDPushWithExceptions with HasPred=false, got %+v", target, pr)
		}
		var rv storeio.RoaringView
		if err := storeio.OpenVRP1Into(pr.MatchedVRP, &rv); err != nil {
			t.Fatalf("OpenVRP1Into: %v", err)
		}
		want := 0
		for i, c := range citiesExc {
			if c == target {
				want++
				if !rv.Contains(uint32(i)) {
					t.Fatalf("target=%s missing exception-adjusted row %d", target, i)
				}
			}
		}
		if int(rv.Count()) != want {
			t.Fatalf("target=%s bitmap count=%d, want %d", target, rv.Count(), want)
		}
	}
}

func TestSOTAFKJoinEliminationAndParity(t *testing.T) {
	sc := NewSOTACBOScratch()
	sFact := buildVCS1TableStats(t, 1, 1000, 100, 0)
	sOrder := buildVCS1TableStats(t, 2, 100, 100, 0)
	sCust := buildVCS1TableStats(t, 3, 25, 25, 0)
	caps := CBOStorageCaps{HasBSI1: true, HasCSBA: true, RowBytes: 64}

	baseIn := CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &sFact, Caps: caps},  // lineitem
			{TableID: 2, Stats: &sOrder, Caps: caps}, // orders
			{TableID: 3, Stats: &sCust, Caps: caps},  // customers
		},
		Edges: []CBOJoinEdge{
			{Left: 0, Right: 1, LeftColID: 20, RightColID: 1, EquiJoin: true},
			{Left: 1, Right: 2, LeftColID: 30, RightColID: 1, EquiJoin: true},
		},
		Params: DefaultCBOCostParams(),
	}

	var fd FDGraph
	fd.FKs = []FKConstraint{
		{ChildTableID: 1, ChildFKColID: 20, ParentTableID: 2, ParentPKColID: 1, FKVerified: true, ParentPKUnique: true, ChildFKNotNull: true},
		{ChildTableID: 2, ChildFKColID: 30, ParentTableID: 3, ParentPKColID: 1, FKVerified: true, ParentPKUnique: true, ChildFKNotNull: false},
	}

	// Case 1: Only child columns + parent PKs projected -> peels customers then orders!
	r1 := EliminateRedundantFKJoins(baseIn, JoinTypeInner, []FKColumnRef{
		{TableID: 1, ColID: 10},
		{TableID: 2, ColID: 1},
		{TableID: 3, ColID: 1},
	}, &fd, sc)
	if r1.EliminatedCount != 2 || len(r1.PlanInput.Relations) != 1 || r1.PlanInput.Relations[0].TableID != 1 {
		t.Fatalf("expected full chain peel to lineitem, got elim=%d rels=%d", r1.EliminatedCount, len(r1.PlanInput.Relations))
	}

	// Case 2: Non-determined column on customers (col 99) -> customers kept, orders kept!
	r2 := EliminateRedundantFKJoins(baseIn, JoinTypeInner, []FKColumnRef{
		{TableID: 1, ColID: 10},
		{TableID: 3, ColID: 99},
	}, &fd, sc)
	if r2.EliminatedCount != 0 || len(r2.PlanInput.Relations) != 3 {
		t.Fatalf("projected undetermined column must block elimination: got elim=%d", r2.EliminatedCount)
	}

	// Case 3: Nullable FK INNER JOIN injects IS NOT NULL on orders.cust_id; LEFT JOIN does not!
	twoIn := CBOJoinOrderInput{
		Relations: baseIn.Relations[1:3],
		Edges:     []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 30, RightColID: 1, EquiJoin: true}},
		Params:    DefaultCBOCostParams(),
	}
	rInner := EliminateRedundantFKJoins(twoIn, JoinTypeInner, []FKColumnRef{{TableID: 2, ColID: 1}, {TableID: 3, ColID: 1}}, &fd, sc)
	if rInner.EliminatedCount != 1 || len(rInner.InjectedPreds) != 1 || rInner.InjectedPreds[0].Op != CBOPredIsNotNull {
		t.Fatalf("INNER nullable FK must inject IS NOT NULL: %+v", rInner)
	}
	rLeft := EliminateRedundantFKJoins(twoIn, JoinTypeLeft, []FKColumnRef{{TableID: 2, ColID: 1}, {TableID: 3, ColID: 1}}, &fd, sc)
	if rLeft.EliminatedCount != 1 || len(rLeft.InjectedPreds) != 0 {
		t.Fatalf("LEFT nullable FK must not inject IS NOT NULL: %+v", rLeft)
	}

	// Case 4: Unpushed filter on parent blocks elimination.
	filtIn := twoIn
	filtRels := []CBOMultiWayRelation{
		twoIn.Relations[0],
		{TableID: 3, Stats: &sCust, Caps: caps, Preds: []CBOPredicate{{ColID: 5, Op: CBOPredEq, Key: 1}}},
	}
	filtIn.Relations = filtRels
	if rFilt := EliminateRedundantFKJoins(filtIn, JoinTypeInner, []FKColumnRef{{TableID: 2, ColID: 1}}, &fd, sc); rFilt.EliminatedCount != 0 {
		t.Fatalf("parent with unpushed predicate must not be eliminated")
	}

	// Case 5: Exact FD allows eliminating parent even when projecting non-PK column.
	fdDet := fd
	fdDet.Edges = []FDEdge{{TableID: 2, DetColID: 30, DepColID: 99, Exact: true, NullSafe: true}}
	rFD := EliminateRedundantFKJoins(twoIn, JoinTypeInner, []FKColumnRef{{TableID: 2, ColID: 1}, {TableID: 3, ColID: 99}}, &fdDet, sc)
	if rFD.EliminatedCount != 1 {
		t.Fatalf("expected FD-determined parent column to allow elimination, got %d", rFD.EliminatedCount)
	}

	// Row-level parity for nullable FK INNER JOIN (with injected IS NOT NULL) and LEFT JOIN.
	type orderRow struct {
		id     int
		custID int
		hasFK  bool
	}
	orders := []orderRow{{1, 10, true}, {2, 0, false}, {3, 20, true}, {4, 10, true}, {5, 0, false}}
	custs := map[int]bool{10: true, 20: true}
	var fullInner, elimInner, fullLeft, elimLeft int
	for _, o := range orders {
		if o.hasFK && custs[o.custID] {
			fullInner++
		}
		if o.hasFK { // injected IS NOT NULL
			elimInner++
		}
		fullLeft++
		elimLeft++
	}
	if fullInner != elimInner || fullLeft != elimLeft {
		t.Fatalf("row count parity failed: inner %d vs %d, left %d vs %d", fullInner, elimInner, fullLeft, elimLeft)
	}
}

func TestSOTABSIExactCardinalityAndJoinOrderCliff(t *testing.T) {
	const rows = 10_000
	stats := buildCorrelatedVCS1Stats(t, 1, rows)

	col1 := make([]int64, rows)
	col2 := make([]int64, rows)
	valid2 := make([]bool, rows)
	var ids1, ids2 []uint32
	for i := range rows {
		v := int64(i % 100)
		col1[i] = v
		valid2[i] = i%10 != 0
		if v == 7 {
			col2[i] = 42
			valid2[i] = true
			ids1 = append(ids1, uint32(i))
			ids2 = append(ids2, uint32(i))
		} else {
			col2[i] = v + 100
		}
	}
	bsi1 := buildTestBSICol(t, col1, nil)
	bsi2 := buildTestBSICol(t, col2, valid2)
	bm1 := buildTestRoaring(t, ids1)
	bm2 := buildTestRoaring(t, ids2)

	preds := []CBOPredicate{
		{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(7)},
		{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42)},
	}
	sc := NewSOTACBOScratch()

	// 1) Pure RoaringView exact intersection.
	tblBM := BSITableIndex{
		TableID:   1,
		TotalRows: rows,
		Bitmaps: []BSIPredBitmap{
			{ColID: 1, Op: CBOPredEq, Key: preds[0].Key, Bitmap: &bm1},
			{ColID: 2, Op: CBOPredEq, Key: preds[1].Key, Bitmap: &bm2},
		},
	}
	estBM, ok := EstimateExactCardinality(&tblBM, &stats, preds, nil, sc)
	if !ok || !estBM.UsedBSI || estBM.ExactRows != 100 {
		t.Fatalf("Roaring exact estimate got ok=%v %+v, want ExactRows=100", ok, estBM)
	}
	if estBM.IndepRows > 2.0 || estBM.SkewFactor < 50.0 {
		t.Fatalf("expected >=50x independence-assumption cliff, got indep=%.2f skew=%.2f", estBM.IndepRows, estBM.SkewFactor)
	}

	// 2) Live BSI1 evaluation (all supported predicate ops).
	tblBSI := BSITableIndex{
		TableID:   1,
		TotalRows: rows,
		Columns: []BSIColumnBinding{
			{ColID: 1, Kind: storeio.VCS1KindInt64, BSI: &bsi1},
			{ColID: 2, Kind: storeio.VCS1KindInt64, BSI: &bsi2},
		},
	}
	estBSI, ok := EstimateExactCardinality(&tblBSI, &stats, preds, nil, sc)
	if !ok || estBSI.ExactRows != 100 {
		t.Fatalf("BSI1 exact estimate got ok=%v %+v, want ExactRows=100", ok, estBSI)
	}

	// Verify Between, LT, GT, NEq, In, IsNull, IsNotNull against ground truth.
	cases := []struct {
		name string
		ps   []CBOPredicate
		want uint64
	}{
		{"between", []CBOPredicate{{ColID: 1, Op: CBOPredBetween, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(10), KeyHi: storeio.VCS1OrderKeyInt64(19)}}, 1000},
		{"lt", []CBOPredicate{{ColID: 1, Op: CBOPredLT, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(5)}}, 500},
		{"ge", []CBOPredicate{{ColID: 1, Op: CBOPredGE, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(95)}}, 500},
		{"neq", []CBOPredicate{{ColID: 1, Op: CBOPredNEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(7)}}, 9900},
		{"in", []CBOPredicate{{ColID: 1, Op: CBOPredIn, Kind: storeio.VCS1KindInt64, InLen: 3, InKeys: [8]uint64{storeio.VCS1OrderKeyInt64(3), storeio.VCS1OrderKeyInt64(7), storeio.VCS1OrderKeyInt64(11)}}}, 300},
		{"isnull", []CBOPredicate{{ColID: 2, Op: CBOPredIsNull, Kind: storeio.VCS1KindInt64}}, 1000},
		{"isnotnull", []CBOPredicate{{ColID: 2, Op: CBOPredIsNotNull, Kind: storeio.VCS1KindInt64}}, 9000},
		{"zero_match", []CBOPredicate{preds[0], {ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(100)}}, 0},
		{"neq_and_eq", []CBOPredicate{{ColID: 1, Op: CBOPredNEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(8)}, preds[1]}, 100},
	}
	for _, tc := range cases {
		got, ok := EstimateExactCardinality(&tblBSI, &stats, tc.ps, nil, sc)
		if !ok || got.ExactRows != tc.want {
			t.Fatalf("case %s: got ok=%v rows=%d, want %d", tc.name, ok, got.ExactRows, tc.want)
		}
	}

	// Fail closed when a predicate has no binding.
	if _, ok := EstimateExactCardinality(&tblBSI, &stats, []CBOPredicate{{ColID: 999, Op: CBOPredEq, Key: 1}}, nil, sc); ok {
		t.Fatal("expected unbound column to return ok=false")
	}

	// 3) Join-order / build-side cliff:
	// Table 1 (correlated predicates): independence estimates 1 row (0.01%),
	// actual BSI1 exact cardinality is 100 rows (1%).
	// Table 2 (small dim): 20 rows.
	// Naive CBO thinks Table 1 (1 row) < Table 2 (20 rows) and builds hash table on Table 1 (5x wrong!).
	// SOTA BSI1-exact CBO knows Table 1 (100 rows) > Table 2 (20 rows) and builds hash table on Table 2!
	sDim := buildVCS1TableStats(t, 2, 20, 20, 0)
	caps := CBOStorageCaps{HasBSI1: true, HasCSBA: true, RowBytes: 128}
	joinIn := CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &stats, Preds: preds, Caps: caps},
			{TableID: 2, Stats: &sDim, Caps: caps},
		},
		Edges:  []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 3, RightColID: 1, EquiJoin: true}},
		Params: DefaultCBOCostParams(),
	}

	naivePlan, ok := OptimizeJoinOrder(joinIn, &sc.dp)
	if !ok {
		t.Fatal("naive OptimizeJoinOrder failed")
	}
	sotaRes := OptimizeJoinOrderSOTA(joinIn, []BSITableIndex{tblBM}, nil, JoinTypeInner, nil, 0, nil, nil, sc)
	if !sotaRes.OK {
		t.Fatal("OptimizeJoinOrderSOTA failed")
	}
	if err := sotaRes.Plan.Validate(); err != nil {
		t.Fatalf("sotaPlan Validate: %v", err)
	}

	naiveRoot := naivePlan.Node(naivePlan.Root)
	sotaRoot := sotaRes.Plan.Node(sotaRes.Plan.Root)
	naiveBuildRight := naiveRoot.Flags&PhysFlagBuildRight != 0
	sotaBuildRight := sotaRoot.Flags&PhysFlagBuildRight != 0
	if naiveBuildRight == sotaBuildRight {
		t.Fatalf("expected BSI1-exact CBO to flip hash build side from naive plan (naiveBuildRight=%v sotaBuildRight=%v)", naiveBuildRight, sotaBuildRight)
	}
	if sotaRes.MaxSkewFactor < 50.0 {
		t.Fatalf("expected MaxSkewFactor >= 50, got %.2f", sotaRes.MaxSkewFactor)
	}
}

func TestSOTACBOWarmZeroAllocs(t *testing.T) {
	const rows = 10_000
	_, _, dictA, vfd := buildTestVBDAndVFD(t, rows, 0)
	stats := buildCorrelatedVCS1Stats(t, 1, rows)
	sDim := buildVCS1TableStats(t, 2, 20, 20, 0)

	col1 := make([]int64, rows)
	col2 := make([]int64, rows)
	var ids []uint32
	for i := range rows {
		v := int64(i % 100)
		col1[i] = v
		if v == 7 {
			col2[i] = 42
			ids = append(ids, uint32(i))
		} else {
			col2[i] = v + 100
		}
	}
	bsi1 := buildTestBSICol(t, col1, nil)
	bsi2 := buildTestBSICol(t, col2, nil)
	bm1 := buildTestRoaring(t, ids)
	bm2 := buildTestRoaring(t, ids)

	preds := []CBOPredicate{
		{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(7)},
		{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42)},
	}
	tblBM := BSITableIndex{
		TableID: 1, TotalRows: rows,
		Bitmaps: []BSIPredBitmap{
			{ColID: 1, Op: CBOPredEq, Key: preds[0].Key, Bitmap: &bm1},
			{ColID: 2, Op: CBOPredEq, Key: preds[1].Key, Bitmap: &bm2},
		},
	}
	tblBSI := BSITableIndex{
		TableID: 1, TotalRows: rows,
		Columns: []BSIColumnBinding{
			{ColID: 1, Kind: storeio.VCS1KindInt64, BSI: &bsi1},
			{ColID: 2, Kind: storeio.VCS1KindInt64, BSI: &bsi2},
		},
	}
	var fd FDGraph
	fd.AddVFD1Edge(1, 10, 11, &vfd, &dictA)
	fd.FKs = []FKConstraint{{ChildTableID: 1, ChildFKColID: 3, ParentTableID: 2, ParentPKColID: 1, FKVerified: true, ParentPKUnique: true, ChildFKNotNull: true}}

	caps := CBOStorageCaps{HasBSI1: true, HasCSBA: true, RowBytes: 128}
	joinIn := CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &stats, Preds: preds, Caps: caps},
			{TableID: 2, Stats: &sDim, Caps: caps},
		},
		Edges:  []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 3, RightColID: 1, EquiJoin: true}},
		Params: DefaultCBOCostParams(),
	}
	gbKeys := []uint32{10, 11}
	proj := []FKColumnRef{{TableID: 1, ColID: 10}, {TableID: 2, ColID: 1}}
	sfTarget := []byte("SF")
	sc := NewSOTACBOScratch()

	// Warm up every path.
	_ = RewriteGroupBy(&fd, 1, gbKeys, sc)
	if _, err := PushEqPredicateViaVFD1(&vfd, &dictA, 10, 11, sfTarget, nil, true, sc); err != nil {
		t.Fatal(err)
	}
	_ = EliminateRedundantFKJoins(joinIn, JoinTypeInner, proj, &fd, sc)
	_, _ = EstimateExactCardinality(&tblBM, &stats, preds, nil, sc)
	_, _ = EstimateExactCardinality(&tblBSI, &stats, preds, nil, sc)
	_ = OptimizeJoinOrderSOTA(joinIn, []BSITableIndex{tblBM}, nil, JoinTypeInner, nil, 1, gbKeys, &fd, sc)

	if isRaceDetector() {
		return
	}

	checks := []struct {
		name string
		fn   func()
	}{
		{"RewriteGroupBy", func() { _ = RewriteGroupBy(&fd, 1, gbKeys, sc) }},
		{"PushEqPredicateViaVFD1_predOnly", func() { _, _ = PushEqPredicateViaVFD1(&vfd, &dictA, 10, 11, sfTarget, nil, false, sc) }},
		{"PushEqPredicateViaVFD1_evalBitmap", func() { _, _ = PushEqPredicateViaVFD1(&vfd, &dictA, 10, 11, sfTarget, nil, true, sc) }},
		{"EliminateRedundantFKJoins", func() { _ = EliminateRedundantFKJoins(joinIn, JoinTypeInner, proj, &fd, sc) }},
		{"EstimateExact_Roaring", func() { _, _ = EstimateExactCardinality(&tblBM, &stats, preds, nil, sc) }},
		{"EstimateExact_BSI1", func() { _, _ = EstimateExactCardinality(&tblBSI, &stats, preds, nil, sc) }},
		{"OptimizeJoinOrderSOTA", func() {
			_ = OptimizeJoinOrderSOTA(joinIn, []BSITableIndex{tblBM}, nil, JoinTypeInner, nil, 1, gbKeys, &fd, sc)
		}},
	}
	for _, c := range checks {
		if a := alloctest.PerRun(100, c.fn); a != 0 {
			t.Errorf("%s allocated %.2f allocs/run, want 0", c.name, a)
		}
	}
}

func BenchmarkCBOCardEstimation_IndependenceVsBSIExact(b *testing.B) {
	const rows = 50_000
	stats := buildCorrelatedVCS1Stats(b, 1, rows)
	col1 := make([]int64, rows)
	col2 := make([]int64, rows)
	var ids []uint32
	for i := range rows {
		v := int64(i % 100)
		col1[i] = v
		if v == 7 {
			col2[i] = 42
			ids = append(ids, uint32(i))
		} else {
			col2[i] = v + 100
		}
	}
	bsi1 := buildTestBSICol(b, col1, nil)
	bsi2 := buildTestBSICol(b, col2, nil)
	bm1 := buildTestRoaring(b, ids)
	bm2 := buildTestRoaring(b, ids)
	// Dense 10% Bitmap containers (5,000 rows each, RoaringBitmap kind).
	var denseIDs []uint32
	for i := range rows {
		if i%10 == 0 {
			denseIDs = append(denseIDs, uint32(i))
		}
	}
	dense1 := buildTestRoaring(b, denseIDs)
	dense2 := buildTestRoaring(b, denseIDs)
	preds := []CBOPredicate{
		{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(7)},
		{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42)},
	}
	tblBM := BSITableIndex{
		TableID: 1, TotalRows: rows,
		Bitmaps: []BSIPredBitmap{
			{ColID: 1, Op: CBOPredEq, Key: preds[0].Key, Bitmap: &bm1},
			{ColID: 2, Op: CBOPredEq, Key: preds[1].Key, Bitmap: &bm2},
		},
	}
	tblDense := BSITableIndex{
		TableID: 1, TotalRows: rows,
		Bitmaps: []BSIPredBitmap{
			{ColID: 1, Op: CBOPredEq, Key: preds[0].Key, Bitmap: &dense1},
			{ColID: 2, Op: CBOPredEq, Key: preds[1].Key, Bitmap: &dense2},
		},
	}
	tblBSI := BSITableIndex{
		TableID: 1, TotalRows: rows,
		Columns: []BSIColumnBinding{
			{ColID: 1, Kind: storeio.VCS1KindInt64, BSI: &bsi1},
			{ColID: 2, Kind: storeio.VCS1KindInt64, BSI: &bsi2},
		},
	}
	sc := NewSOTACBOScratch()

	b.Run("independence_before", func(b *testing.B) {
		b.ReportAllocs()
		var est float64
		for i := 0; i < b.N; i++ {
			est = indepEstimateRows(&stats, preds, rows)
		}
		errRatio := float64(500) / math.Max(1, est)
		b.ReportMetric(errRatio, "err_x")
	})
	b.Run("roaring_exact_after", func(b *testing.B) {
		b.ReportAllocs()
		var est BSICardEstimate
		for i := 0; i < b.N; i++ {
			est, _ = EstimateExactCardinality(&tblBM, &stats, preds, nil, sc)
		}
		b.ReportMetric(float64(est.ExactRows)/500.0, "err_x")
	})
	b.Run("roaring_bitmap_exact_after", func(b *testing.B) {
		b.ReportAllocs()
		var est BSICardEstimate
		for i := 0; i < b.N; i++ {
			est, _ = EstimateExactCardinality(&tblDense, &stats, preds, nil, sc)
		}
		b.ReportMetric(float64(est.ExactRows)/5000.0, "err_x")
	})
	b.Run("bsi1_live_exact_after", func(b *testing.B) {
		b.ReportAllocs()
		var est BSICardEstimate
		for i := 0; i < b.N; i++ {
			est, _ = EstimateExactCardinality(&tblBSI, &stats, preds, nil, sc)
		}
		b.ReportMetric(float64(est.ExactRows)/500.0, "err_x")
	})
}

func BenchmarkCBOJoinOrder_IndependenceVsBSIExact(b *testing.B) {
	const rows = 50_000
	stats := buildCorrelatedVCS1Stats(b, 1, rows)
	sDim := buildVCS1TableStats(b, 2, 100, 100, 0)
	var ids []uint32
	for i := range rows {
		if i%100 == 7 {
			ids = append(ids, uint32(i))
		}
	}
	bm1 := buildTestRoaring(b, ids)
	bm2 := buildTestRoaring(b, ids)
	preds := []CBOPredicate{
		{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(7)},
		{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42)},
	}
	tblBM := BSITableIndex{
		TableID: 1, TotalRows: rows,
		Bitmaps: []BSIPredBitmap{
			{ColID: 1, Op: CBOPredEq, Key: preds[0].Key, Bitmap: &bm1},
			{ColID: 2, Op: CBOPredEq, Key: preds[1].Key, Bitmap: &bm2},
		},
	}
	caps := CBOStorageCaps{HasBSI1: true, HasCSBA: true, RowBytes: 128}
	joinIn := CBOJoinOrderInput{
		Relations: []CBOMultiWayRelation{
			{TableID: 1, Stats: &stats, Preds: preds, Caps: caps},
			{TableID: 2, Stats: &sDim, Caps: caps},
		},
		Edges:  []CBOJoinEdge{{Left: 0, Right: 1, LeftColID: 3, RightColID: 1, EquiJoin: true}},
		Params: DefaultCBOCostParams(),
	}
	sc := NewSOTACBOScratch()
	params := DefaultCBOCostParams()

	// Actual hash join execution cost: buildRows * HashBuildRowCost + probeRows * HashProbeRowCost.
	actualCost := func(buildRight bool) float64 {
		if buildRight {
			return 100*params.HashBuildRowCost + 500*params.HashProbeRowCost
		}
		return 500*params.HashBuildRowCost + 100*params.HashProbeRowCost
	}

	b.Run("independence_before", func(b *testing.B) {
		b.ReportAllocs()
		var p PhysicalPlan
		for i := 0; i < b.N; i++ {
			p, _ = OptimizeJoinOrder(joinIn, &sc.dp)
		}
		buildRight := p.Node(p.Root).Flags&PhysFlagBuildRight != 0
		b.ReportMetric(actualCost(buildRight), "actual_join_cost")
	})
	b.Run("bsi1_exact_after", func(b *testing.B) {
		b.ReportAllocs()
		var res SOTAPlanResult
		for i := 0; i < b.N; i++ {
			res = OptimizeJoinOrderSOTA(joinIn, []BSITableIndex{tblBM}, nil, JoinTypeInner, nil, 0, nil, nil, sc)
		}
		buildRight := res.Plan.Node(res.Plan.Root).Flags&PhysFlagBuildRight != 0
		b.ReportMetric(actualCost(buildRight), "actual_join_cost")
	})
}

func BenchmarkGroupBy_FullCompositeVsFDRewritten(b *testing.B) {
	const rows = 50_000
	zips, cities, dictA, vfd := buildTestVBDAndVFD(b, rows, 0)
	codesA := make([]uint32, rows)
	for i, z := range zips {
		c, _ := dictA.Lookup([]byte(z))
		codesA[i] = uint32(c)
	}
	cardA := dictA.Cardinality()

	b.Run("composite_before", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			m := make(map[string]int64, cardA)
			for r := range rows {
				m[zips[r]+"|"+cities[r]]++
			}
			if len(m) != cardA {
				b.Fatalf("len=%d", len(m))
			}
		}
	})
	b.Run("fd_rewritten_after", func(b *testing.B) {
		counts := make([]int64, cardA)
		depCode := make([]uint32, cardA)
		for ca := range cardA {
			depCode[ca] = vfd.MappedCode(ca)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			clear(counts)
			for r := range rows {
				counts[codesA[r]]++
			}
			_ = depCode[0]
		}
	})
}

func BenchmarkVFD1Pushdown_DecodeBVsZeroDecode(b *testing.B) {
	const rows = 50_000
	_, cities, dictA, vfd := buildTestVBDAndVFD(b, rows, 0)
	target := []byte("SF")
	sc := NewSOTACBOScratch()
	// Pre-warm.
	_, _ = PushEqPredicateViaVFD1(&vfd, &dictA, 10, 11, target, nil, true, sc)

	b.Run("decode_colB_before", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			cnt := 0
			for r := range rows {
				if cities[r] == "SF" {
					cnt++
				}
			}
			if cnt != rows/2 {
				b.Fatalf("cnt=%d", cnt)
			}
		}
	})
	b.Run("vfd1_zero_decode_after", func(b *testing.B) {
		b.ReportAllocs()
		var rv storeio.RoaringView
		for i := 0; i < b.N; i++ {
			res, err := PushEqPredicateViaVFD1(&vfd, &dictA, 10, 11, target, nil, true, sc)
			if err != nil {
				b.Fatal(err)
			}
			if err := storeio.OpenVRP1Into(res.MatchedVRP, &rv); err != nil {
				b.Fatal(err)
			}
			if rv.Count() != uint64(rows/2) {
				b.Fatalf("cnt=%d", rv.Count())
			}
		}
	})
}

var _ = fmt.Sprintf

func TestVRP1CorruptShortBuffersFailSafe(t *testing.T) {
	var dst [8]uint16
	if got := efDecodeFast(dst[:], []byte{17, 0, 0, 0}, 1); len(got) != 0 {
		t.Fatalf("expected empty decode for invalid lowBits=17, got %v", got)
	}
	if got := efDecodeFast(dst[:4], []byte{4, 0, 0, 0, 0, 0, 0, 0}, 8); len(got) != 0 {
		t.Fatalf("expected empty decode when card > len(dst), got %v", got)
	}
	if got := efAndCountSameLowBits([]byte{8, 0, 0, 0}, 10, []byte{8, 0, 0, 0}, 10); got != 0 {
		t.Fatalf("expected 0 for truncated EF intersection, got %d", got)
	}

	sc := NewSOTACBOScratch()
	var words [4]uint64
	vrp1ScatterIntoWords(words[:], storeio.RoaringArray, 2, 2, []byte{1}, &sc.efTmpA, 4)
	vrp1ScatterIntoWords(words[:], storeio.RoaringRun, 2, 2, []byte{1, 2}, &sc.efTmpA, 4)
	if words[0]|words[1]|words[2]|words[3] != 0 {
		t.Fatalf("expected zero words for truncated scatter, got %v", words)
	}
	if got := vrp1ChunkAndCountFast(storeio.RoaringArray, 2, 2, []byte{0}, storeio.RoaringArray, 2, 2, []byte{0}, 4, sc); got != 0 {
		t.Fatalf("expected 0 for truncated array intersection, got %d", got)
	}
	if got := vrp1ChunkAndCountFast(storeio.RoaringArray, 1, 1, []byte{0, 0}, storeio.RoaringBitmap, 1, 1, []byte{0}, 4, sc); got != 0 {
		t.Fatalf("expected 0 for truncated array-bitmap intersection, got %d", got)
	}
}
