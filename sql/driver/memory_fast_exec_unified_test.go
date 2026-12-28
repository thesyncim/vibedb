package driver

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/query"
)

func TestMemoryFastExecUnifiedEnginesParityAndZeroAllocs(t *testing.T) {
	s := NewMemorySession()
	t.Cleanup(func() { _ = s.Close() })

	const rows = 4096
	rng := rand.New(rand.NewPCG(202612, 999111))
	tbl := populateMemoryBenchTable(t, s, "u_events", rows, rng)
	rightT := populateMemoryBenchTable(t, s, "u_right", 512, rand.New(rand.NewPCG(1234, 5678)))
	idCol := tbl.columnIndex("id")
	grpCol := tbl.columnIndex("grp")
	valCol := tbl.columnIndex("val")
	tagCol := tbl.columnIndex("tag")
	rTagCol := rightT.columnIndex("tag")

	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	t.Cleanup(func() { _ = exec.Close() })

	// 1. Zone-map PartialEvalInto: BlockSkip + BlockAllMatch + BlockPartial.
	zProg := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(100),
			exprjit.Binary(exprjit.OpGt, 0, 1),
			exprjit.ColRef(1),
		},
		FilterNode: 2,
		ValueNode:  3,
		Sink:       exprjit.SinkSumI64,
	}
	var zRes exprjit.EvalResult
	st, err := exec.EvalExprWithZoneMap(tbl, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{},
		[]exprjit.ColRange{{Min: -500, Max: 50}, {Min: 0, Max: 63}}, zProg, &zRes)
	if err != nil || st != exprjit.BlockSkip || zRes.Count != 0 {
		t.Fatalf("expected BlockSkip: st=%v err=%v res=%+v", st, err, zRes)
	}
	st, err = exec.EvalExprWithZoneMap(tbl, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{},
		[]exprjit.ColRange{{Min: 101, Max: 999}, {Min: 0, Max: 63}}, zProg, &zRes)
	if err != nil || st != exprjit.BlockAllMatch || zRes.Count != rows {
		t.Fatalf("expected BlockAllMatch: st=%v err=%v res=%+v", st, err, zRes)
	}
	rngVal, ok := exec.ComputeColumnRange(tbl, valCol, nil)
	if !ok || rngVal.Min >= rngVal.Max {
		t.Fatalf("unexpected ComputeColumnRange: %+v ok=%v", rngVal, ok)
	}

	// 2. OpInBitset64 + OpBitsetLookup semi-join probe.
	const inMask = uint64(0b10101010) // grp in {1, 3, 5, 7}
	inProg := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.InBitset64(0, 0, inMask),
			exprjit.ColRef(1),
		},
		FilterNode: 1,
		ValueNode:  2,
		Sink:       exprjit.SinkSumI64,
	}
	var inRes exprjit.EvalResult
	if err := exec.EvalExpr(tbl, []int{grpCol, valCol}, [exprjit.MaxCols][]uint64{}, inProg, &inRes); err != nil {
		t.Fatalf("OpInBitset64: %v", err)
	}
	var wantInCnt uint64
	var wantInSum int64
	for i := range rows {
		g := tbl.rows.columns.integer(grpCol, i, tbl.rows.first)
		if g >= 0 && g < 64 && (inMask&(1<<uint(g))) != 0 {
			wantInCnt++
			wantInSum += tbl.rows.columns.integer(valCol, i, tbl.rows.first)
		}
	}
	if inRes.Count != wantInCnt || inRes.Sum != wantInSum {
		t.Fatalf("OpInBitset64 mismatch: got=%+v want=(cnt=%d,sum=%d)", inRes, wantInCnt, wantInSum)
	}

	bitset := make([]uint64, 1)
	bitset[0] = (1 << 2) | (1 << 10) | (1 << 20)
	bsProg := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.BitsetLookup(0),
			exprjit.ColRef(1),
		},
		FilterNode: 1,
		ValueNode:  2,
		Sink:       exprjit.SinkSumI64,
	}
	var bsRes exprjit.EvalResult
	if err := exec.EvalSemiJoinBitset(tbl, []int{grpCol, valCol}, [exprjit.MaxCols][]uint64{}, bitset, 64, bsProg, &bsRes); err != nil {
		t.Fatalf("OpBitsetLookup: %v", err)
	}
	var wantBSCnt uint64
	var wantBSSum int64
	for i := range rows {
		g := tbl.rows.columns.integer(grpCol, i, tbl.rows.first)
		if g == 2 || g == 10 || g == 20 {
			wantBSCnt++
			wantBSSum += tbl.rows.columns.integer(valCol, i, tbl.rows.first)
		}
	}
	if bsRes.Count != wantBSCnt || bsRes.Sum != wantBSSum {
		t.Fatalf("OpBitsetLookup mismatch: got=%+v want=(cnt=%d,sum=%d)", bsRes, wantBSCnt, wantBSSum)
	}

	// 3. Float64 NEON/AVX2 SinkSumF64.
	fVals := make([]float64, rows)
	var wantF64Sum float64
	var wantF64Cnt uint64
	for i := range rows {
		fVals[i] = float64(i%200) * 0.25
		if fVals[i] > 10.0 {
			wantF64Cnt++
			wantF64Sum += fVals[i]
		}
	}
	fProg := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.F64ColRef(0),
			exprjit.F64Const(10.0),
			exprjit.Binary(exprjit.OpF64Gt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       exprjit.SinkSumF64,
	}
	var fCols [exprjit.MaxCols][]float64
	fCols[0] = fVals
	var fRes exprjit.EvalResult
	if err := exec.EvalF64Expr(fCols, rows, [exprjit.MaxCols][]uint64{}, fProg, &fRes); err != nil {
		t.Fatalf("EvalF64Expr: %v", err)
	}
	if fRes.Count != wantF64Cnt || math.Abs(fRes.SumF64-wantF64Sum) > 1e-6 {
		t.Fatalf("EvalF64Expr mismatch: got=(cnt=%d,sum=%.4f) want=(%d,%.4f)", fRes.Count, fRes.SumF64, wantF64Cnt, wantF64Sum)
	}

	// 4. Packed uint8 direct SIMD over dictionary-encoded tag column (width=8? create 20-tag table or check page width).
	tagW := tbl.rows.columns.fields[tagCol].pages[0].width
	if tagW == 8 || tagW == 16 {
		pq := exprjit.PackedQuery{Width: tagW, Op: exprjit.OpEq, C0: 1, Sink: exprjit.SinkCount}
		var pRes exprjit.EvalResult
		_, used, err := exec.EvalPackedColumnInto(tbl, tagCol, pq, &pRes)
		if err != nil {
			t.Fatalf("EvalPackedColumnInto: %v", err)
		}
		if used {
			var want uint64
			for i := range rows {
				if tbl.rows.columns.fields[tagCol].code(i) == 1 {
					want++
				}
			}
			if pRes.Count != want {
				t.Fatalf("EvalPackedColumnInto count=%d want=%d", pRes.Count, want)
			}
		}
	}
	// Dedicated 16-tag uint8 table guaranteeing width == 8 for direct packed SIMD.
	columnExec(t, s, "CREATE TABLE p8(id BIGINT PRIMARY KEY, code BIGINT NOT NULL)")
	insP8 := runtimePrepare(t, s, "INSERT INTO p8(id,code) VALUES (?,?)")
	for i := range 512 {
		_, _ = insP8.Exec(t.Context(), []any{int64(i + 1), int64(i % 100)})
	}
	p8Tbl, _, _ := s.conn.temps.lookup("p8")
	pq8 := exprjit.PackedQuery{Width: 8, Op: exprjit.OpBetween, C0: 20, C1: 60, Sink: exprjit.SinkCount}
	var p8Res exprjit.EvalResult
	_, p8Used, err := exec.EvalPackedColumnInto(p8Tbl, p8Tbl.columnIndex("code"), pq8, &p8Res)
	if err != nil || !p8Used {
		t.Fatalf("EvalPackedColumnInto p8: used=%v err=%v", p8Used, err)
	}
	var wantP8 uint64
	for i := range 512 {
		// zigzag(i%100) is stored directly in p8.code; verify exact parity with stored raw byte
		raw := p8Tbl.rows.columns.fields[p8Tbl.columnIndex("code")].code(i)
		if int64(raw) >= 20 && int64(raw) <= 60 {
			wantP8++
		}
	}
	if p8Res.Count != wantP8 {
		t.Fatalf("EvalPackedColumnInto p8 count=%d want=%d", p8Res.Count, wantP8)
	}

	// 5. Compressed-domain RLE, DictDomainEquiJoin, and FORRange.
	runs := []pipe.RLEGroupRun{
		{GroupCode: 1, Val: 10, RunLen: 100},
		{GroupCode: 2, Val: -5, RunLen: 50},
		{GroupCode: 1, Val: 20, RunLen: 10},
	}
	rleOut := exec.RLEGroupSumCountMinMaxInto(runs)
	if len(rleOut) != 2 {
		t.Fatalf("RLE len=%d want 2", len(rleOut))
	}
	djCnt, err := exec.DictDomainEquiJoinCountInto(tbl, tagCol, -1, rightT, rTagCol, -1)
	if err != nil {
		t.Fatalf("DictDomainEquiJoinCountInto: %v", err)
	}
	djPairs, err := exec.DictDomainEquiJoinInto(tbl, tagCol, -1, rightT, rTagCol, -1)
	if err != nil || uint64(len(djPairs)) != djCnt {
		t.Fatalf("DictDomainEquiJoinInto pairs=%d cnt=%d err=%v", len(djPairs), djCnt, err)
	}
	// Exact cross-check: 8 balanced tags => (4096/8)*(512/8)*8 = 262,144 matches.
	if djCnt != 262144 {
		t.Fatalf("DictDomainEquiJoinCountInto=%d want=262144", djCnt)
	}
	forU16 := []uint16{0, 10, 20, 30, 40, 50}
	forRes := FORRangeSumCountU16Into(forU16, 1000, nil, 1010, 1040)
	if forRes.Count != 4 || forRes.Sum != 4100 || forRes.Min != 1010 || forRes.Max != 1040 {
		t.Fatalf("FORRangeSumCountU16Into=%+v", forRes)
	}

	// 6. DPhyp hypergraph join planner.
	hg := &query.HyperGraph{
		Relations: []query.HyperRelation{
			{Name: "orders", Rows: 10000, Width: 64, PKColID: 1},
			{Name: "customers", Rows: 1000, Width: 48, PKColID: 1},
			{Name: "items", Rows: 50000, Width: 32, PKColID: 1},
		},
		Edges: []query.HyperEdge{
			{LeftRel: 0, RightRel: 1, LeftCol: 2, RightCol: 1, LeftNDV: 1000, RightNDV: 1000, EquiJoin: true},
			{LeftRel: 0, RightRel: 2, LeftCol: 1, RightCol: 2, LeftNDV: 10000, RightNDV: 10000, EquiJoin: true},
		},
	}
	plan, err := exec.PlanJoinHypergraph(hg)
	if err != nil || plan.Root < 0 || plan.EstRows <= 0 {
		t.Fatalf("PlanJoinHypergraph: err=%v root=%d est=%.2f", err, plan.Root, plan.EstRows)
	}

	// 7. ART pointer-free SWAR index + range scan.
	if err := exec.BuildARTIndex(tbl, idCol); err != nil {
		t.Fatalf("BuildARTIndex: %v", err)
	}
	if row, ok := exec.GetART(42); !ok || row != 41 {
		t.Fatalf("GetART(42)=(%d,%v) want (41,true)", row, ok)
	}
	var scanned int
	exec.RangeScanART(10, 19, func(_ uint64) bool {
		scanned++
		return true
	})
	if scanned != 10 {
		t.Fatalf("RangeScanART [10,19]=%d want 10", scanned)
	}

	// 8. BFF1 Binary Fuse filter (zero false negatives).
	if err := exec.BuildBinaryFuse8(tbl, idCol); err != nil {
		t.Fatalf("BuildBinaryFuse8: %v", err)
	}
	for id := int64(1); id <= rows; id++ {
		if !exec.MaybeContainsKey(id) {
			t.Fatalf("BFF1 false negative on id=%d", id)
		}
	}

	// 9. bytemap zero-string() dictionary lookup.
	if err := exec.BuildDictBytemap(tbl, tagCol); err != nil {
		t.Fatalf("BuildDictBytemap: %v", err)
	}
	if _, ok := exec.LookupDictBytemap([]byte(`"alpha"`)); !ok {
		t.Fatalf("LookupDictBytemap missing alpha")
	}

	// 10. MVB1 zero-header MVCC snapshot visibility.
	mvcc, base, err := exec.NewSnapshotMVCC(tbl, valCol)
	if err != nil {
		t.Fatalf("NewSnapshotMVCC: %v", err)
	}
	orig := base[0]
	if err := mvcc.Update(0, 10, 99999, base); err != nil {
		t.Fatalf("MVCC Update: %v", err)
	}
	if v, vis := mvcc.Read(0, 5, base); !vis || v != orig {
		t.Fatalf("MVCC Read@5 got=(%d,%v) want=(%d,true)", v, vis, orig)
	}
	if v, vis := mvcc.Read(0, 10, base); !vis || v != 99999 {
		t.Fatalf("MVCC Read@10 got=(%d,%v) want=(99999,true)", v, vis)
	}

	// 11. XCR1 & FRL1 snapshot compression roundtrips.
	idSlice, _ := tbl.rows.decodeInt64ColumnInto(idCol, nil)
	valSlice, _ := tbl.rows.decodeInt64ColumnInto(valCol, nil)
	xFrame, err := exec.EncodeSnapshotXCR1Into(nil, []codec.XCR1Column{
		{Kind: codec.XCR1Int64, Ints: idSlice},
		{Kind: codec.XCR1Int64, Ints: valSlice},
	})
	if err != nil {
		t.Fatalf("EncodeSnapshotXCR1Into: %v", err)
	}
	var xDec codec.XCR1Decoded
	if err := exec.DecodeSnapshotXCR1Into(&xDec, xFrame); err != nil {
		t.Fatalf("DecodeSnapshotXCR1Into: %v", err)
	}
	if !slices.Equal(xDec.IntsData[0], idSlice) || !slices.Equal(xDec.IntsData[1], valSlice) {
		t.Fatalf("XCR1 roundtrip mismatch")
	}

	fFrame, _, err := exec.EncodeSnapshotFRL1Into(nil, []codec.FormulaColumn{
		{Kind: codec.FormulaInt64, Ints: idSlice},
		{Kind: codec.FormulaInt64, Ints: valSlice},
	})
	if err != nil {
		t.Fatalf("EncodeSnapshotFRL1Into: %v", err)
	}
	frlView, err := exec.OpenSnapshotFRL1(fFrame)
	if err != nil || frlView.RowCount() != rows {
		t.Fatalf("OpenSnapshotFRL1: err=%v rows=%d", err, frlView.RowCount())
	}

	// Warm 0.00 allocs/run gates across hot paths.
	if memFastRaceEnabled() {
		return
	}
	// Prime JIT past promotion threshold (4 hits) before measuring warm 0 allocs.
	grpValCols := []int{grpCol, valCol}
	noNulls := [exprjit.MaxCols][]uint64{}
	for range 5 {
		_ = exec.EvalExpr(tbl, grpValCols, noNulls, inProg, &inRes)
		_ = exec.EvalSemiJoinBitset(tbl, grpValCols, noNulls, bitset, 64, bsProg, &bsRes)
		_ = exec.EvalF64Expr(fCols, rows, noNulls, fProg, &fRes)
	}
	_, _ = exec.PlanJoinHypergraph(hg)
	_ = exec.RLEGroupSumCountMinMaxInto(runs)
	_, _ = exec.DictDomainEquiJoinCountInto(tbl, tagCol, -1, rightT, rTagCol, -1)
	_ = FORRangeSumCountU16Into(forU16, 1000, nil, 1010, 1040)

	zeroChecks := []struct {
		name string
		fn   func()
	}{
		{"OpInBitset64", func() {
			var r exprjit.EvalResult
			_ = exec.EvalExpr(tbl, grpValCols, noNulls, inProg, &r)
		}},
		{"OpBitsetLookup", func() {
			var r exprjit.EvalResult
			_ = exec.EvalSemiJoinBitset(tbl, grpValCols, noNulls, bitset, 64, bsProg, &r)
		}},
		{"EvalF64Expr", func() {
			var r exprjit.EvalResult
			_ = exec.EvalF64Expr(fCols, rows, noNulls, fProg, &r)
		}},
		{"RLEGroupBy", func() {
			_ = exec.RLEGroupSumCountMinMaxInto(runs)
		}},
		{"DictJoinCount", func() {
			_, _ = exec.DictDomainEquiJoinCountInto(tbl, tagCol, -1, rightT, rTagCol, -1)
		}},
		{"FORRangeU16", func() {
			_ = FORRangeSumCountU16Into(forU16, 1000, nil, 1010, 1040)
		}},
		{"DPhyp", func() {
			_, _ = exec.PlanJoinHypergraph(hg)
		}},
		{"ARTGet", func() {
			_, _ = exec.GetART(42)
		}},
		{"BFF1Contains", func() {
			_ = exec.MaybeContainsKey(42)
		}},
		{"BytemapGet", func() {
			_, _ = exec.LookupDictBytemap([]byte(`"alpha"`))
		}},
	}
	for _, tc := range zeroChecks {
		if a := testing.AllocsPerRun(20, tc.fn); a != 0 {
			t.Fatalf("%s warm allocs/run=%v want 0", tc.name, a)
		}
	}
}

func BenchmarkMemoryFastExecUnified100k(b *testing.B) {
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	const rows = 100_000
	tbl := populateMemoryBenchTable(b, s, "bu_events", rows, rand.New(rand.NewPCG(77, 88)))
	rightT := populateMemoryBenchTable(b, s, "bu_right", 10_000, rand.New(rand.NewPCG(99, 11)))
	idCol := tbl.columnIndex("id")
	grpCol := tbl.columnIndex("grp")
	valCol := tbl.columnIndex("val")
	tagCol := tbl.columnIndex("tag")
	rTagCol := rightT.columnIndex("tag")

	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	b.Cleanup(func() { _ = exec.Close() })

	_ = exec.BuildARTIndex(tbl, idCol)
	_ = exec.BuildBinaryFuse8(tbl, idCol)
	_ = exec.BuildDictBytemap(tbl, tagCol)

	fVals := make([]float64, rows)
	for i := range rows {
		fVals[i] = float64(i%500) * 0.5
	}
	var fCols [exprjit.MaxCols][]float64
	fCols[0] = fVals
	fProg := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.F64ColRef(0),
			exprjit.F64Const(50.0),
			exprjit.Binary(exprjit.OpF64Gt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       exprjit.SinkSumF64,
	}
	inProg := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.InBitset64(0, 0, 0b1010101010),
			exprjit.ColRef(1),
		},
		FilterNode: 1,
		ValueNode:  2,
		Sink:       exprjit.SinkSumI64,
	}
	// Warm JIT.
	for range 5 {
		var r exprjit.EvalResult
		_ = exec.EvalF64Expr(fCols, rows, [exprjit.MaxCols][]uint64{}, fProg, &r)
		_ = exec.EvalExpr(tbl, []int{grpCol, valCol}, [exprjit.MaxCols][]uint64{}, inProg, &r)
	}

	b.Run("ZoneMapSkip_100k", func(b *testing.B) {
		zProg := &exprjit.Program{
			NumCols:    1,
			Nodes:      []exprjit.Node{exprjit.ColRef(0), exprjit.ConstI64(999999), exprjit.Binary(exprjit.OpGt, 0, 1)},
			FilterNode: 2, Sink: exprjit.SinkCount,
		}
		rng := []exprjit.ColRange{{Min: -500, Max: 1500}}
		for range b.N {
			var r exprjit.EvalResult
			_, _ = exec.EvalExprWithZoneMap(tbl, []int{valCol}, [exprjit.MaxCols][]uint64{}, rng, zProg, &r)
		}
	})
	b.Run("F64Sum_NEON_100k", func(b *testing.B) {
		for range b.N {
			var r exprjit.EvalResult
			_ = exec.EvalF64Expr(fCols, rows, [exprjit.MaxCols][]uint64{}, fProg, &r)
		}
	})
	b.Run("InBitset64_100k", func(b *testing.B) {
		for range b.N {
			var r exprjit.EvalResult
			_ = exec.EvalExpr(tbl, []int{grpCol, valCol}, [exprjit.MaxCols][]uint64{}, inProg, &r)
		}
	})
	b.Run("DictJoinCount_100kx10k", func(b *testing.B) {
		for range b.N {
			_, _ = exec.DictDomainEquiJoinCountInto(tbl, tagCol, -1, rightT, rTagCol, -1)
		}
	})
	b.Run("ART_PointGet", func(b *testing.B) {
		for i := range b.N {
			_, _ = exec.GetART(int64(i%rows) + 1)
		}
	})
	b.Run("BFF1_Contains", func(b *testing.B) {
		for i := range b.N {
			_ = exec.MaybeContainsKey(int64(i%rows) + 1)
		}
	})
	b.Run("Bytemap_Lookup", func(b *testing.B) {
		k := []byte(`"alpha"`)
		for range b.N {
			_, _ = exec.LookupDictBytemap(k)
		}
	})
}
