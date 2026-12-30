package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestCheckedMulAddInt64(t *testing.T) {
	cases := []struct {
		sum, val int64
		wt       uint64
		want     int64
		ok       bool
	}{
		{0, 100, 3, 300, true},
		{math.MaxInt64 - 10, 5, 2, math.MaxInt64, true},
		{math.MaxInt64 - 10, 6, 2, 0, false},
		{math.MinInt64 + 10, -5, 2, math.MinInt64, true},
		{math.MinInt64 + 10, -6, 2, 0, false},
		{0, math.MinInt64, 1, math.MinInt64, true},
		{0, math.MinInt64, 2, 0, false},
		{-100, math.MaxInt64, 1, math.MaxInt64 - 100, true},
		{-1, 1, uint64(math.MaxInt64) + 1, math.MaxInt64, true},
		{0, 1, uint64(math.MaxInt64) + 1, 0, false},
		{math.MaxInt64, 0, math.MaxUint64, math.MaxInt64, true},
		{42, math.MinInt64, 0, 42, true},
		{math.MaxInt64, -1, math.MaxUint64, math.MinInt64, true},
		{math.MaxInt64 - 1, -1, math.MaxUint64, 0, false},
	}
	for i, tc := range cases {
		got, ok := checkedMulAddInt64(tc.sum, tc.val, tc.wt)
		if ok != tc.ok || (ok && got != tc.want) {
			t.Fatalf("case %d (%d + %d*%d): got (%d, %v), want (%d, %v)",
				i, tc.sum, tc.val, tc.wt, got, ok, tc.want, tc.ok)
		}
	}
}

type pipelineSaleRow struct {
	sku        string
	skuNull    bool
	region     string
	regionNull bool
	status     string
	active     bool
	cents      int64
	centsNull  bool
	score      float64
	scoreNull  bool
}

type pipelineOfferRow struct {
	sku     string
	skuNull bool
	active  bool
}

func makePipelineSalesSnap(t testing.TB, name string, rows []pipelineSaleRow) (*durable.Snapshot, func()) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name+".vjc")
	spec := []columnbatch.ColSpec{
		{Name: "sku", Type: columnbatch.TypeBytes},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "status", Type: columnbatch.TypeBytes},
		{Name: "active", Type: columnbatch.TypeBool},
		{Name: "cents", Type: columnbatch.TypeInt64},
		{Name: "score", Type: columnbatch.TypeFloat64},
	}
	tbl, f := openExecTestTable(t, path, spec)
	n := len(rows)
	if n > 0 {
		nw := columnbatch.NullWords(n)
		var wb columnbatch.WideBatch
		wb.ResetSchema(spec...)
		for ci := range spec {
			wb.Cols[ci].Nulls = make([]uint64, nw)
			wb.Cols[ci].Rows = n
		}
		wb.Cols[0].Refs = make([]uint64, n)
		wb.Cols[1].Refs = make([]uint64, n)
		wb.Cols[2].Refs = make([]uint64, n)
		wb.Cols[3].Bools = make([]uint64, nw)
		wb.Cols[4].I64 = make([]int64, n)
		wb.Cols[5].F64 = make([]float64, n)
		wb.Rows = n

		rowKeys := make([][]byte, n)
		for i, r := range rows {
			rk := make([]byte, 8)
			binary.BigEndian.PutUint64(rk, uint64(i+1))
			rowKeys[i] = rk

			if r.skuNull {
				wb.Cols[0].SetNull(i)
			} else {
				off := len(wb.Cols[0].Arena)
				wb.Cols[0].Arena = append(wb.Cols[0].Arena, r.sku...)
				wb.Cols[0].Refs[i] = columnbatch.PackRef(off, len(r.sku))
			}
			if r.regionNull {
				wb.Cols[1].SetNull(i)
			} else {
				off := len(wb.Cols[1].Arena)
				wb.Cols[1].Arena = append(wb.Cols[1].Arena, r.region...)
				wb.Cols[1].Refs[i] = columnbatch.PackRef(off, len(r.region))
			}
			off := len(wb.Cols[2].Arena)
			wb.Cols[2].Arena = append(wb.Cols[2].Arena, r.status...)
			wb.Cols[2].Refs[i] = columnbatch.PackRef(off, len(r.status))
			if r.active {
				wb.Cols[3].Bools[i>>6] |= 1 << uint(i&63)
			}
			if r.centsNull {
				wb.Cols[4].SetNull(i)
			} else {
				wb.Cols[4].I64[i] = r.cents
			}
			if r.scoreNull {
				wb.Cols[5].SetNull(i)
			} else {
				wb.Cols[5].F64[i] = r.score
			}
		}
		if err := tbl.PutColumnarWideBatch(rowKeys, &wb, nil, nil); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatalf("put %s: %v", name, err)
		}
	}
	snap := new(durable.Snapshot)
	if err := tbl.SnapshotInto(snap); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatalf("snapshot %s: %v", name, err)
	}
	return snap, func() {
		snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

func makePipelineOffersSnap(t testing.TB, name string, rows []pipelineOfferRow) (*durable.Snapshot, func()) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name+".vjc")
	spec := []columnbatch.ColSpec{
		{Name: "sku", Type: columnbatch.TypeBytes},
		{Name: "active", Type: columnbatch.TypeBool},
	}
	tbl, f := openExecTestTable(t, path, spec)
	n := len(rows)
	if n > 0 {
		nw := columnbatch.NullWords(n)
		var wb columnbatch.WideBatch
		wb.ResetSchema(spec...)
		for ci := range spec {
			wb.Cols[ci].Nulls = make([]uint64, nw)
			wb.Cols[ci].Rows = n
		}
		wb.Cols[0].Refs = make([]uint64, n)
		wb.Cols[1].Bools = make([]uint64, nw)
		wb.Rows = n
		rowKeys := make([][]byte, n)
		for i, r := range rows {
			rk := make([]byte, 8)
			binary.BigEndian.PutUint64(rk, uint64(i+1))
			rowKeys[i] = rk
			if r.skuNull {
				wb.Cols[0].SetNull(i)
			} else {
				off := len(wb.Cols[0].Arena)
				wb.Cols[0].Arena = append(wb.Cols[0].Arena, r.sku...)
				wb.Cols[0].Refs[i] = columnbatch.PackRef(off, len(r.sku))
			}
			if r.active {
				wb.Cols[1].Bools[i>>6] |= 1 << uint(i&63)
			}
		}
		if err := tbl.PutColumnarWideBatch(rowKeys, &wb, nil, nil); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatalf("put %s: %v", name, err)
		}
	}
	snap := new(durable.Snapshot)
	if err := tbl.SnapshotInto(snap); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatalf("snapshot %s: %v", name, err)
	}
	return snap, func() {
		snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

func makePipelineSalesData(n int, includeNaN bool) ([]pipelineSaleRow, []pipelineOfferRow) {
	skus := []string{"sku-a", "sku-b", "sku-c", "sku-d", "sku-missing"}
	regions := []string{"eu-west", "eu-central", "us-east", "ap-south"}
	statuses := []string{"paid", "settled", "pending", "refunded"}
	sales := make([]pipelineSaleRow, n)
	for i := range n {
		r := pipelineSaleRow{
			sku:        skus[i%len(skus)],
			skuNull:    i%29 == 0,
			region:     regions[i%len(regions)],
			regionNull: i%23 == 0,
			status:     statuses[i%len(statuses)],
			active:     i%3 != 0,
			cents:      int64((i%17)+1)*100 - 300,
			centsNull:  i%19 == 0,
			score:      float64((i%11)-5) * 1.5,
			scoreNull:  i%31 == 0,
		}
		if includeNaN && i%47 == 0 {
			r.score = math.NaN()
		}
		sales[i] = r
	}
	offers := []pipelineOfferRow{
		{sku: "sku-a", active: true},
		{sku: "sku-a", active: true},  // duplicate active SKU (weight=2)
		{sku: "sku-a", active: false}, // inactive (excluded)
		{sku: "sku-b", active: true},
		{sku: "sku-b", active: true},
		{sku: "sku-b", active: true}, // weight=3
		{sku: "sku-c", active: false},
		{sku: "sku-d", active: true},
		{skuNull: true, active: true},
	}
	return sales, offers
}

func TestWeightedZeroPairJoinAndOracle(t *testing.T) {
	salesAll, offers := makePipelineSalesData(512, true)
	sales0, sales1 := salesAll[:256], salesAll[256:]
	fs0, cf0 := makePipelineSalesSnap(t, "ws0", sales0)
	defer cf0()
	fs1, cf1 := makePipelineSalesSnap(t, "ws1", sales1)
	defer cf1()
	ds, cd := makePipelineOffersSnap(t, "wd", offers)
	defer cd()

	// Reference oracle.
	type grpAgg struct {
		cnt, centsCnt, sum, mn, mx int64
		hasCents                   bool
		scoreCnt                   int64
		scoreSum, scoreMn, scoreMx float64
		hasScore                   bool
	}
	freq := map[string]int64{}
	for _, o := range offers {
		if !o.skuNull && o.active {
			freq[o.sku]++
		}
	}
	oracle := map[string]*grpAgg{}
	for _, s := range salesAll {
		if s.skuNull || (s.status != "paid" && s.status != "settled") {
			continue
		}
		w := freq[s.sku]
		if w == 0 {
			continue
		}
		key := "<NULL>"
		if !s.regionNull {
			key = s.region
		}
		g := oracle[key]
		if g == nil {
			g = &grpAgg{}
			oracle[key] = g
		}
		g.cnt += w
		if !s.centsNull {
			g.centsCnt += w
			g.sum += s.cents * w
			if !g.hasCents {
				g.mn, g.mx, g.hasCents = s.cents, s.cents, true
			} else {
				if s.cents < g.mn {
					g.mn = s.cents
				}
				if s.cents > g.mx {
					g.mx = s.cents
				}
			}
		}
		if !s.scoreNull {
			g.scoreCnt += w
			g.scoreSum += s.score * float64(w)
			if !g.hasScore {
				g.scoreMn, g.scoreMx, g.hasScore = s.score, s.score, true
			} else {
				g.scoreMn = float64MinPG(g.scoreMn, s.score)
				g.scoreMx = float64MaxPG(g.scoreMx, s.score)
			}
		}
	}

	spec := CompressedJoinSpec{
		FactSnaps: []*durable.Snapshot{fs0, fs1},
		FactCol:   0,
		FactPreds: []CompressedPredicate{{Kind: PredBytesIn, Col: 2, BytesIn: [][]byte{[]byte("paid"), []byte("settled")}}},
		DimSnaps:  []*durable.Snapshot{ds},
		DimCol:    0,
		DimPreds:  []CompressedPredicate{{Kind: PredBoolEq, Col: 1, BoolVal: true}},
		Grouped:   true,
		GroupSide: 0,
		GroupCol:  1,
		Outputs: []CompressedJoinOutput{
			{Header: "region", Kind: JoinOutputGroupKey, Side: 0, Col: 1},
			{Header: "cnt", Kind: JoinOutputCountStar},
			{Header: "sum_c", Kind: JoinOutputSum, Side: 0, Col: 4},
			{Header: "min_c", Kind: JoinOutputMin, Side: 0, Col: 4},
			{Header: "max_c", Kind: JoinOutputMax, Side: 0, Col: 4},
			{Header: "cnt_c", Kind: JoinOutputCountCol, Side: 0, Col: 4},
			{Header: "min_s", Kind: JoinOutputMin, Side: 0, Col: 5},
			{Header: "max_s", Kind: JoinOutputMax, Side: 0, Col: 5},
		},
		Order: []CompressedJoinOrder{{OutCol: 0}},
	}

	for _, workers := range []int{1, 2} {
		spec.Workers = workers
		var exec Exec
		cur, handled, err := CompressedDictEquiJoinInto(&exec, spec)
		if err != nil || !handled {
			t.Fatalf("workers=%d: handled=%v err=%v", workers, handled, err)
		}
		cs := exec.ColumnarCompressedStats()
		if exec.Stats.JoinPairs != 0 || cs.JoinPairsEmitted != 0 || cs.JoinFreqFastPath != 2 ||
			cs.FactStringsExpanded != 0 || cs.FullColumnsDecoded != 0 || cs.DictEntriesEvaluated == 0 ||
			cs.OutputGroups != uint64(len(oracle)) {
			t.Fatalf("workers=%d bad telemetry: stats=%+v cs=%+v wantGroups=%d", workers, exec.Stats, cs, len(oracle))
		}
		gotRows := 0
		for cur.Next() {
			gotRows++
			k := "<NULL>"
			if !cur.Cell(0).IsNull() {
				k = cur.Cell(0).text
			}
			want := oracle[k]
			if want == nil {
				t.Fatalf("workers=%d unexpected group %q", workers, k)
			}
			cnt, _ := cur.Cell(1).Int64()
			sum, _ := cur.Cell(2).Int64()
			mn, _ := cur.Cell(3).Int64()
			mx, _ := cur.Cell(4).Int64()
			ccnt, _ := cur.Cell(5).Int64()
			smn, _ := cur.Cell(6).Float64()
			smx, _ := cur.Cell(7).Float64()
			if cnt != want.cnt || sum != want.sum || mn != want.mn || mx != want.mx || ccnt != want.centsCnt {
				t.Fatalf("workers=%d group %q mismatch: got (%d,%d,%d,%d,%d) want (%d,%d,%d,%d,%d)",
					workers, k, cnt, sum, mn, mx, ccnt, want.cnt, want.sum, want.mn, want.mx, want.centsCnt)
			}
			if want.hasScore {
				if math.IsNaN(want.scoreMn) != math.IsNaN(smn) || (!math.IsNaN(want.scoreMn) && smn != want.scoreMn) {
					t.Fatalf("workers=%d group %q min_score got %v want %v", workers, k, smn, want.scoreMn)
				}
				if math.IsNaN(want.scoreMx) != math.IsNaN(smx) || (!math.IsNaN(want.scoreMx) && smx != want.scoreMx) {
					t.Fatalf("workers=%d group %q max_score got %v want %v", workers, k, smx, want.scoreMx)
				}
			}
		}
		if gotRows != len(oracle) {
			t.Fatalf("workers=%d got %d rows want %d", workers, gotRows, len(oracle))
		}
	}

	// Overflow check: cents near MaxInt64 with dim multiplicity 2 must decline cleanly.
	ovSales := []pipelineSaleRow{{sku: "sku-a", region: "eu", status: "paid", active: true, cents: math.MaxInt64 - 1}}
	ovOffers := []pipelineOfferRow{{sku: "sku-a", active: true}, {sku: "sku-a", active: true}}
	ovFS, closeOvFS := makePipelineSalesSnap(t, "ov_f", ovSales)
	defer closeOvFS()
	ovDS, closeOvDS := makePipelineOffersSnap(t, "ov_d", ovOffers)
	defer closeOvDS()
	var ovExec Exec
	_, ovHandled, ovErr := CompressedDictEquiJoinInto(&ovExec, CompressedJoinSpec{
		FactSnaps: []*durable.Snapshot{ovFS},
		FactCol:   0,
		DimSnaps:  []*durable.Snapshot{ovDS},
		DimCol:    0,
		Grouped:   true,
		GroupSide: 0,
		GroupCol:  1,
		Outputs: []CompressedJoinOutput{
			{Header: "region", Kind: JoinOutputGroupKey, Side: 0, Col: 1},
			{Header: "sum_c", Kind: JoinOutputSum, Side: 0, Col: 4},
		},
	})
	if ovErr != nil || ovHandled {
		t.Fatalf("expected clean fallback on int64 overflow: handled=%v err=%v", ovHandled, ovErr)
	}

	// Warm allocation check on weighted zero-pair join.
	var allocExec Exec
	allocSpec := spec
	allocSpec.Workers = 1
	allocSpec.Outputs = allocSpec.Outputs[:5] // region, cnt, sum_c, min_c, max_c
	allocSpec.Order = nil
	if _, ok, err := CompressedDictEquiJoinInto(&allocExec, allocSpec); err != nil || !ok {
		t.Fatalf("alloc warmup: ok=%v err=%v", ok, err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		cur, ok, err := CompressedDictEquiJoinInto(&allocExec, allocSpec)
		if err != nil || !ok {
			t.Fatalf("alloc run: ok=%v err=%v", ok, err)
		}
		for cur.Next() {
		}
	})
	// CompressedDictEquiJoinInto has 4 pre-existing harness allocs/op (304 B);
	// probeFreqWeighted adds 0 new allocs.
	if allocs > 4 {
		t.Fatalf("expected <= 4 warm allocs/op (0 new beyond baseline) on weighted zero-pair join, got %.2f", allocs)
	}

	// Small unique dimension table (EncPlain/non-dict) must still hit the zero-pair freq path.
	t.Run("small_unique_plain_dim_zero_pairs", func(t *testing.T) {
		smallOffers := []pipelineOfferRow{
			{sku: "sku-a", active: true},
			{sku: "sku-b", active: true},
			{sku: "sku-c", active: false},
			{sku: "sku-d", active: true},
		}
		sd, closeSD := makePipelineOffersSnap(t, "wd_small", smallOffers)
		defer closeSD()
		smallSpec := CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{fs0},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{sd},
			DimCol:    0,
			DimPreds:  []CompressedPredicate{{Kind: PredBoolEq, Col: 1, BoolVal: true}},
			Grouped:   true,
			GroupSide: 0,
			GroupCol:  1,
			Outputs: []CompressedJoinOutput{
				{Header: "region", Kind: JoinOutputGroupKey, Side: 0, Col: 1},
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum_c", Kind: JoinOutputSum, Side: 0, Col: 4},
			},
		}
		var ex Exec
		cur, handled, err := CompressedDictEquiJoinInto(&ex, smallSpec)
		if err != nil || !handled {
			t.Fatalf("small dim: handled=%v err=%v", handled, err)
		}
		cs := ex.ColumnarCompressedStats()
		if ex.Stats.JoinPairs != 0 || cs.JoinFreqFastPath == 0 || cs.FullColumnsDecoded != 0 {
			t.Fatalf("small dim expected zero-pair freq fast path, got stats=%+v cs=%+v", ex.Stats, cs)
		}
		seen := 0
		for cur.Next() {
			seen++
		}
		if seen == 0 {
			t.Fatalf("small dim returned 0 rows")
		}
	})
}

func TestDirectEncodedScalarAggAndDictGroupBy(t *testing.T) {
	sales, _ := makePipelineSalesData(1024, true)
	snap, closeSnap := makePipelineSalesSnap(t, "agg_sales", sales)
	defer closeSnap()
	schema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types: []columnbatch.ColType{
			columnbatch.TypeBytes,
			columnbatch.TypeBytes,
			columnbatch.TypeBytes,
			columnbatch.TypeBool,
			columnbatch.TypeInt64,
			columnbatch.TypeFloat64,
		},
	}

	// 1. Direct encoded scalar agg: COUNT(*), SUM(cents), MIN(cents), MAX(cents)
	// Test both mixed-encoding sales (exactness) and RLE-encoded sales (forced direct encoded path).
	qScalar, err := PrepareStatement(`SELECT COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales`)
	if err != nil {
		t.Fatalf("PrepareStatement scalar: %v", err)
	}
	var wantCnt, wantCentsCnt, wantSum, wantMin, wantMax int64
	hasCents := false
	for _, s := range sales {
		wantCnt++
		if !s.centsNull {
			wantCentsCnt++
			wantSum += s.cents
			if !hasCents {
				wantMin, wantMax, hasCents = s.cents, s.cents, true
			} else {
				wantMin = min(wantMin, s.cents)
				wantMax = max(wantMax, s.cents)
			}
		}
	}
	var exec Exec
	cur, err := qScalar.RunInto(&exec, FromFileColumnar(snap, schema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("run scalar: err=%v", err)
	}
	gotCnt, _ := cur.Cell(0).Int64()
	gotSum, _ := cur.Cell(1).Int64()
	gotMin, _ := cur.Cell(2).Int64()
	gotMax, _ := cur.Cell(3).Int64()
	if gotCnt != wantCnt || gotSum != wantSum || gotMin != wantMin || gotMax != wantMax {
		t.Fatalf("scalar mismatch: got (%d,%d,%d,%d) want (%d,%d,%d,%d)",
			gotCnt, gotSum, gotMin, gotMax, wantCnt, wantSum, wantMin, wantMax)
	}
	rleSnap, closeRLESnap := makeRLEIntSalesSnap(t, "agg_rle_sales", 4096)
	defer closeRLESnap()
	rleSchema := &ColumnarSchema{
		Columns: []string{"region", "cents"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeInt64},
	}
	cur, err = qScalar.RunInto(&exec, FromFileColumnar(rleSnap, rleSchema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("run rle scalar: err=%v", err)
	}
	cs := exec.ColumnarCompressedStats()
	if cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
		t.Fatalf("expected direct encoded scalar agg with 0 full cols decoded on RLE, got %+v", cs)
	}

	// 2. General multi-agg dict GROUP BY with IN + BOOL + LIKE predicates and PG NaN float64 MIN/MAX.
	qGrp, err := PrepareStatement(`SELECT region, COUNT(*), SUM(cents), MIN(cents), MAX(cents), MIN(score), MAX(score) FROM sales WHERE status IN ('paid', 'settled') AND active = true AND region LIKE 'eu%' GROUP BY region`)
	if err != nil {
		t.Fatalf("PrepareStatement grp: %v", err)
	}
	type gRow struct {
		cnt, sum, mn, mx int64
		hasCents         bool
		smn, smx         float64
		hasScore         bool
	}
	wantGrp := map[string]*gRow{}
	for _, s := range sales {
		if s.regionNull || (s.status != "paid" && s.status != "settled") || !s.active {
			continue
		}
		if len(s.region) < 2 || s.region[:2] != "eu" {
			continue
		}
		g := wantGrp[s.region]
		if g == nil {
			g = &gRow{}
			wantGrp[s.region] = g
		}
		g.cnt++
		if !s.centsNull {
			g.sum += s.cents
			if !g.hasCents {
				g.mn, g.mx, g.hasCents = s.cents, s.cents, true
			} else {
				g.mn = min(g.mn, s.cents)
				g.mx = max(g.mx, s.cents)
			}
		}
		if !s.scoreNull {
			if !g.hasScore {
				g.smn, g.smx, g.hasScore = s.score, s.score, true
			} else {
				g.smn = float64MinPG(g.smn, s.score)
				g.smx = float64MaxPG(g.smx, s.score)
			}
		}
	}
	cur, err = qGrp.RunInto(&exec, FromFileColumnar(snap, schema), nil)
	if err != nil {
		t.Fatalf("run grp: %v", err)
	}
	cs = exec.ColumnarCompressedStats()
	if cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 || cs.OutputGroups != uint64(len(wantGrp)) {
		t.Fatalf("expected direct dict group by with 0 full cols decoded, got cs=%+v wantGroups=%d", cs, len(wantGrp))
	}
	gotRegions := []string{}
	for cur.Next() {
		reg := cur.Cell(0).text
		gotRegions = append(gotRegions, reg)
		w := wantGrp[reg]
		if w == nil {
			t.Fatalf("unexpected region %q", reg)
		}
		c, _ := cur.Cell(1).Int64()
		sm, _ := cur.Cell(2).Int64()
		mn, _ := cur.Cell(3).Int64()
		mx, _ := cur.Cell(4).Int64()
		smn, _ := cur.Cell(5).Float64()
		smx, _ := cur.Cell(6).Float64()
		if c != w.cnt || sm != w.sum || mn != w.mn || mx != w.mx {
			t.Fatalf("region %q mismatch: got (%d,%d,%d,%d) want (%d,%d,%d,%d)", reg, c, sm, mn, mx, w.cnt, w.sum, w.mn, w.mx)
		}
		if w.hasScore {
			if math.IsNaN(smn) != math.IsNaN(w.smn) || (!math.IsNaN(w.smn) && smn != w.smn) {
				t.Fatalf("region %q min_score got %v want %v", reg, smn, w.smn)
			}
			if math.IsNaN(smx) != math.IsNaN(w.smx) || (!math.IsNaN(w.smx) && smx != w.smx) {
				t.Fatalf("region %q max_score got %v want %v", reg, smx, w.smx)
			}
		}
	}
	slices.Sort(gotRegions)
	if len(gotRegions) != len(wantGrp) {
		t.Fatalf("got regions %v, want %d", gotRegions, len(wantGrp))
	}

	// 3. Single-agg SUM over nullable measure: a group whose measure rows are ALL NULL must still emit (groupKey, NULL).
	t.Run("all_null_measure_group_preserved", func(t *testing.T) {
		nullSales := make([]pipelineSaleRow, 64)
		for i := range nullSales {
			if i < 32 {
				nullSales[i] = pipelineSaleRow{sku: "s", region: "all-null", status: "paid", active: true, centsNull: true}
			} else {
				nullSales[i] = pipelineSaleRow{sku: "s", region: "non-null", status: "paid", active: true, cents: 10}
			}
		}
		ns, closeNS := makePipelineSalesSnap(t, "null_grp_sales", nullSales)
		defer closeNS()
		qNullSum, err := PrepareStatement(`SELECT region, SUM(cents) FROM sales GROUP BY region`)
		if err != nil {
			t.Fatal(err)
		}
		var ex Exec
		cur, err := qNullSum.RunInto(&ex, FromFileColumnar(ns, schema), nil)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]struct {
			isNull bool
			val    int64
		}{}
		for cur.Next() {
			reg := cur.Cell(0).text
			if cur.Cell(1).IsNull() {
				got[reg] = struct {
					isNull bool
					val    int64
				}{isNull: true}
			} else {
				v, _ := cur.Cell(1).Int64()
				got[reg] = struct {
					isNull bool
					val    int64
				}{val: v}
			}
		}
		if len(got) != 2 {
			t.Fatalf("expected 2 groups (including all-null), got %+v", got)
		}
		if !got["all-null"].isNull {
			t.Fatalf("expected all-null group SUM to be NULL, got %+v", got["all-null"])
		}
		if got["non-null"].isNull || got["non-null"].val != 320 {
			t.Fatalf("expected non-null group SUM=320, got %+v", got["non-null"])
		}
		if cs := ex.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
			t.Fatalf("expected direct encoded dict group by, got %+v", cs)
		}
	})
}

func makeRLEIntSalesSnap(t testing.TB, name string, n int) (*durable.Snapshot, func()) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name+".vjc")
	spec := []columnbatch.ColSpec{
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "cents", Type: columnbatch.TypeInt64},
	}
	tbl, f := openExecTestTable(t, path, spec)
	nw := columnbatch.NullWords(n)
	var wb columnbatch.WideBatch
	wb.ResetSchema(spec...)
	wb.Cols[0].Nulls = make([]uint64, nw)
	wb.Cols[0].Refs = make([]uint64, n)
	wb.Cols[0].Rows = n
	wb.Cols[1].Nulls = make([]uint64, nw)
	wb.Cols[1].I64 = make([]int64, n)
	wb.Cols[1].Rows = n
	wb.Rows = n
	regions := []string{"eu-west", "eu-central", "us-east", "ap-south"}
	rowKeys := make([][]byte, n)
	for i := range n {
		rk := make([]byte, 8)
		binary.BigEndian.PutUint64(rk, uint64(i+1))
		rowKeys[i] = rk
		reg := regions[(i/64)%len(regions)]
		off := len(wb.Cols[0].Arena)
		wb.Cols[0].Arena = append(wb.Cols[0].Arena, reg...)
		wb.Cols[0].Refs[i] = columnbatch.PackRef(off, len(reg))
		wb.Cols[1].I64[i] = int64((i/128)%8+1) * 100
	}
	if err := tbl.PutColumnarWideBatch(rowKeys, &wb, nil, nil); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatalf("put %s: %v", name, err)
	}
	snap := new(durable.Snapshot)
	if err := tbl.SnapshotInto(snap); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatalf("snapshot %s: %v", name, err)
	}
	return snap, func() {
		snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

func BenchmarkWeightedJoin(b *testing.B) {
	b.Run("WeightedGroupByRegion_SumCents_CountStar", func(b *testing.B) {
		sales, offers := makePipelineSalesData(4096, false)
		var tb testing.T
		fs, cf := makePipelineSalesSnap(&tb, "bwj_f", sales)
		defer cf()
		ds, cd := makePipelineOffersSnap(&tb, "bwj_d", offers)
		defer cd()
		spec := CompressedJoinSpec{
			FactSnaps: []*durable.Snapshot{fs},
			FactCol:   0,
			FactPreds: []CompressedPredicate{{Kind: PredBytesIn, Col: 2, BytesIn: [][]byte{[]byte("paid"), []byte("settled")}}},
			DimSnaps:  []*durable.Snapshot{ds},
			DimCol:    0,
			DimPreds:  []CompressedPredicate{{Kind: PredBoolEq, Col: 1, BoolVal: true}},
			Grouped:   true,
			GroupSide: 0,
			GroupCol:  1,
			Outputs: []CompressedJoinOutput{
				{Header: "region", Kind: JoinOutputGroupKey, Side: 0, Col: 1},
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum_c", Kind: JoinOutputSum, Side: 0, Col: 4},
			},
		}
		var exec Exec
		if _, ok, err := CompressedDictEquiJoinInto(&exec, spec); err != nil || !ok {
			b.Fatalf("warmup: ok=%v err=%v", ok, err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, ok, err := CompressedDictEquiJoinInto(&exec, spec)
			if err != nil || !ok {
				b.Fatalf("join: ok=%v err=%v", ok, err)
			}
			for cur.Next() {
			}
		}
	})
}

func BenchmarkEncodedAgg(b *testing.B) {
	b.Run("RLE_Sum_Min_Max_16384", func(b *testing.B) {
		var tb testing.T
		snap, closeSnap := makeRLEIntSalesSnap(&tb, "beagg_rle", 16384)
		defer closeSnap()
		schema := &ColumnarSchema{
			Columns: []string{"region", "cents"},
			Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeInt64},
		}
		q, err := PrepareStatement(`SELECT COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales`)
		if err != nil {
			b.Fatal(err)
		}
		var exec Exec
		if _, err := q.RunInto(&exec, FromFileColumnar(snap, schema), nil); err != nil {
			b.Fatal(err)
		}
		if cs := exec.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
			b.Fatalf("expected direct encoded agg, got %+v", cs)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, err := q.RunInto(&exec, FromFileColumnar(snap, schema), nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
		}
	})
}

func BenchmarkEncodedGroupBy(b *testing.B) {
	b.Run("DictRegion_MultiAgg_16384", func(b *testing.B) {
		var tb testing.T
		snap, closeSnap := makeRLEIntSalesSnap(&tb, "begrp_dict", 16384)
		defer closeSnap()
		schema := &ColumnarSchema{
			Columns: []string{"region", "cents"},
			Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeInt64},
		}
		q, err := PrepareStatement(`SELECT region, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region`)
		if err != nil {
			b.Fatal(err)
		}
		var exec Exec
		if _, err := q.RunInto(&exec, FromFileColumnar(snap, schema), nil); err != nil {
			b.Fatal(err)
		}
		if cs := exec.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
			b.Fatalf("expected direct encoded dict group by, got %+v", cs)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, err := q.RunInto(&exec, FromFileColumnar(snap, schema), nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
		}
	})
}

func TestExplainCompressedJSONOmitWhenNil(t *testing.T) {
	q, err := PrepareStatement(`SELECT COUNT(*) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := q.ExplainAnalyze(ExplainOptions{}, ExplainAnalysis{Rows: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) == 0 {
		t.Fatal("empty explain json")
	}
	if strings.Contains(out, `"compressed"`) {
		t.Fatalf("expected non-columnar EXPLAIN ANALYZE to omit compressed, got %s", out)
	}
	cs := CompressedExecStats{
		BlocksSkippedMinMax:     2,
		BlocksSkippedVTT1:       1,
		DictEntriesEvaluated:    16,
		FactStringsExpanded:     0,
		JoinPairsEmitted:        0,
		FullColumnsDecoded:      0,
		NumericValuesUnpacked:   64,
		DirectEncodedAggStripes: 4,
		JoinFreqFastPath:        2,
		OutputGroups:            4,
	}
	out2, err := q.ExplainAnalyze(ExplainOptions{}, ExplainAnalysis{Rows: 4, CompressedStats: &cs})
	if err != nil {
		t.Fatal(err)
	}
	for _, needle := range []string{
		`"compressed":{`,
		`"stripes_skipped":3`,
		`"dict_entries_evaluated":16`,
		`"fact_strings_expanded":0`,
		`"join_pairs_materialized":0`,
		`"full_columns_decoded":0`,
		`"numeric_values_unpacked":64`,
		`"direct_encoded_agg_stripes":4`,
		`"join_freq_fast_path":2`,
		`"output_groups":4`,
	} {
		if !strings.Contains(out2, needle) {
			t.Fatalf("expected %s in %s", needle, out2)
		}
	}
}

var _ = fmt.Sprintf

func TestInt64JoinWithDimPayloadDoesNotCollapseBitset(t *testing.T) {
	dimSpec := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "code", Type: columnbatch.TypeBytes},
		{Name: "weight", Type: columnbatch.TypeInt64},
	}
	dimPath := filepath.Join(t.TempDir(), "dims.vjc")
	dimTbl, dimF := openExecTestTable(t, dimPath, dimSpec)
	defer func() { _ = dimTbl.Close(); _ = dimF.Close() }()

	codes := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
	weights := []int64{10, 20, 30, 40, 50, 60, 70, 80}
	var dimWB columnbatch.WideBatch
	dimWB.ResetSchema(dimSpec...)
	dimNW := columnbatch.NullWords(len(codes))
	for ci := range dimSpec {
		dimWB.Cols[ci].Nulls = make([]uint64, dimNW)
		dimWB.Cols[ci].Rows = len(codes)
	}
	dimWB.Cols[0].I64 = make([]int64, len(codes))
	dimWB.Cols[1].Refs = make([]uint64, len(codes))
	dimWB.Cols[2].I64 = make([]int64, len(codes))
	dimWB.Rows = len(codes)
	dimKeys := make([][]byte, len(codes))
	for i := range codes {
		rk := make([]byte, 8)
		binary.BigEndian.PutUint64(rk, uint64(i+1))
		dimKeys[i] = rk
		dimWB.Cols[0].I64[i] = int64(i + 1)
		off := len(dimWB.Cols[1].Arena)
		dimWB.Cols[1].Arena = append(dimWB.Cols[1].Arena, codes[i]...)
		dimWB.Cols[1].Refs[i] = columnbatch.PackRef(off, len(codes[i]))
		dimWB.Cols[2].I64[i] = weights[i]
	}
	if err := dimTbl.PutColumnarWideBatch(dimKeys, &dimWB, nil, nil); err != nil {
		t.Fatalf("put dims: %v", err)
	}
	dimSnap := new(durable.Snapshot)
	if err := dimTbl.SnapshotInto(dimSnap); err != nil {
		t.Fatalf("snapshot dims: %v", err)
	}
	defer dimSnap.Close()

	itemSpec := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "dim_id", Type: columnbatch.TypeInt64},
		{Name: "val", Type: columnbatch.TypeInt64},
	}
	itemPath := filepath.Join(t.TempDir(), "items.vjc")
	itemTbl, itemF := openExecTestTable(t, itemPath, itemSpec)
	defer func() { _ = itemTbl.Close(); _ = itemF.Close() }()

	const nItems = 64
	var itemWB columnbatch.WideBatch
	itemWB.ResetSchema(itemSpec...)
	itemNW := columnbatch.NullWords(nItems)
	for ci := range itemSpec {
		itemWB.Cols[ci].Nulls = make([]uint64, itemNW)
		itemWB.Cols[ci].Rows = nItems
		itemWB.Cols[ci].I64 = make([]int64, nItems)
	}
	itemWB.Rows = nItems
	itemKeys := make([][]byte, nItems)
	wantCnt := make([]int64, len(codes))
	wantSum := make([]int64, len(codes))
	for i := range nItems {
		rk := make([]byte, 8)
		binary.BigEndian.PutUint64(rk, uint64(i+1))
		itemKeys[i] = rk
		di := i % len(codes)
		val := int64(i + 1)
		itemWB.Cols[0].I64[i] = int64(i + 1)
		itemWB.Cols[1].I64[i] = int64(di + 1)
		itemWB.Cols[2].I64[i] = val
		wantCnt[di]++
		wantSum[di] += val
	}
	if err := itemTbl.PutColumnarWideBatch(itemKeys, &itemWB, nil, nil); err != nil {
		t.Fatalf("put items: %v", err)
	}
	itemSnap := new(durable.Snapshot)
	if err := itemTbl.SnapshotInto(itemSnap); err != nil {
		t.Fatalf("snapshot items: %v", err)
	}
	defer itemSnap.Close()

	var ex Exec
	defer ex.Release()
	cur, handled, err := CompressedDictEquiJoinInto(&ex, CompressedJoinSpec{
		JoinMode:  columnbatch.JoinInner,
		FactSnaps: []*durable.Snapshot{itemSnap},
		FactCol:   1,
		DimSnaps:  []*durable.Snapshot{dimSnap},
		DimCol:    0,
		Grouped:   true,
		GroupSide: 1,
		GroupCol:  1, // d.code (d.id is intentionally absent from Outputs/DimPreds)
		Outputs: []CompressedJoinOutput{
			{Header: "code", Kind: JoinOutputGroupKey, Side: 1, Col: 1},
			{Header: "cnt", Kind: JoinOutputCountStar},
			{Header: "sum_val", Kind: JoinOutputSum, Side: 0, Col: 2},
			{Header: "max_w", Kind: JoinOutputMax, Side: 1, Col: 2},
		},
		Order: []CompressedJoinOrder{{OutCol: 0}},
	})
	if err != nil || !handled {
		t.Fatalf("CompressedDictEquiJoinInto: handled=%v err=%v", handled, err)
	}
	got := map[string][3]int64{}
	for cur.Next() {
		code := cur.Cell(0).text
		cnt, _ := cur.Cell(1).Int64()
		sumVal, _ := cur.Cell(2).Int64()
		maxW, _ := cur.Cell(3).Int64()
		got[code] = [3]int64{cnt, sumVal, maxW}
	}
	if len(got) != len(codes) {
		t.Fatalf("got %d groups (%v), want %d", len(got), got, len(codes))
	}
	for i, code := range codes {
		row, ok := got[code]
		if !ok {
			t.Fatalf("missing group %q", code)
		}
		if row[0] != wantCnt[i] || row[1] != wantSum[i] || row[2] != weights[i] {
			t.Fatalf("group %q got (cnt=%d, sum=%d, max_w=%d), want (%d, %d, %d)",
				code, row[0], row[1], row[2], wantCnt[i], wantSum[i], weights[i])
		}
	}
}
