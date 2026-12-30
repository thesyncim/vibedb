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
		// Note: small plain-encoded offers dim decodes its 1 join-key col honestly.
		if exec.Stats.JoinPairs != 0 || cs.JoinPairsEmitted != 0 || cs.JoinFreqFastPath != 2 ||
			cs.FactStringsExpanded != 0 || cs.FullColumnsDecoded != 1 || cs.DictEntriesEvaluated == 0 ||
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
		// Plain-encoded dim decodes its 1 join-key col honestly.
		if ex.Stats.JoinPairs != 0 || cs.JoinFreqFastPath == 0 || cs.FullColumnsDecoded != 1 {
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

func TestWeightedFloat64JoinStrictParity(t *testing.T) {
	// Unit-level IEEE-754 bit-exact parity checks for checkedWeightedAddFloat64.
	seqAdd := func(sum, v float64, wt uint64) (float64, bool) {
		acc := sum
		for range wt {
			next, ok := checkedAddFloat64(acc, v)
			if !ok {
				return 0, false
			}
			acc = next
		}
		return acc, true
	}
	cases := []struct {
		name   string
		sum, v float64
		wt     uint64
		wantOK bool
	}{
		{"zero_weight", 1.5, 0.1, 0, true},
		{"point1_x1", 0, 0.1, 1, true},
		{"point1_x2", 0, 0.1, 2, true},
		{"point1_x3", 0, 0.1, 3, true},
		{"point1_x6", 0, 0.1, 6, true},
		{"point1_x7", 0, 0.1, 7, true},
		{"point1_x10", 0, 0.1, 10, true},
		{"point1_x100", 0, 0.1, 100, true},
		{"exact_boundary_2p53_p1", 0, float64(uint64(1)<<53) + 1.0, 3, true},
		{"neg_zero", math.Copysign(0, -1), math.Copysign(0, -1), 5, true},
		{"pos_zero", 0, 0, 5, true},
		{"subnormal", 0, math.SmallestNonzeroFloat64, 7, true},
		{"nan_val", 1.0, math.NaN(), 4, true},
		{"nan_sum", math.NaN(), 1.0, 4, true},
		{"pos_inf", 1.0, math.Inf(1), 4, true},
		{"neg_inf", 1.0, math.Inf(-1), 4, true},
		{"overflow_max", math.MaxFloat64, math.MaxFloat64, 2, false},
		{"exact_int_wt2000", 0, 10.0, 2000, true},
		{"non_exact_wt1100_fallback", 0, 0.1, 1100, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := checkedWeightedAddFloat64(tc.sum, tc.v, tc.wt)
			if ok != tc.wantOK {
				t.Fatalf("ok=%v want=%v (got=%v)", ok, tc.wantOK, got)
			}
			if !ok {
				return
			}
			if tc.wt <= 1024 {
				want, wantOK := seqAdd(tc.sum, tc.v, tc.wt)
				if wantOK != ok {
					t.Fatalf("seq ok=%v got ok=%v", wantOK, ok)
				}
				if math.IsNaN(want) != math.IsNaN(got) ||
					(!math.IsNaN(want) && math.Float64bits(got) != math.Float64bits(want)) {
					t.Fatalf("bit mismatch: got=%.17g (0x%x) want=%.17g (0x%x)",
						got, math.Float64bits(got), want, math.Float64bits(want))
				}
				if tc.name == "point1_x6" && got != 0.6 {
					t.Fatalf("0.1 * 6 sequential addition must be 0.6, got %.17g", got)
				}
			} else if tc.name == "exact_int_wt2000" && got != 20000.0 {
				t.Fatalf("10.0 * 2000 got %.17g want 20000", got)
			}
		})
	}

	// End-to-end join check: 0.1 repeated across weight-6 dim produces exact 0.6 (not 0.6000000000000001).
	sales := make([]pipelineSaleRow, 64)
	for i := range sales {
		sales[i] = pipelineSaleRow{
			sku:    "s1",
			region: "eu",
			status: "paid",
			active: true,
			cents:  10,
			score:  0.1,
		}
	}
	offers := make([]pipelineOfferRow, 6)
	for i := range offers {
		offers[i] = pipelineOfferRow{sku: "s1", active: true}
	}
	salesSnap, closeSales := makePipelineSalesSnap(t, "f64_sales", sales)
	defer closeSales()
	offersSnap, closeOffers := makePipelineOffersSnap(t, "f64_offers", offers)
	defer closeOffers()

	var ex Exec
	defer ex.Release()
	cur, handled, err := CompressedDictEquiJoinInto(&ex, CompressedJoinSpec{
		JoinMode:  columnbatch.JoinInner,
		FactSnaps: []*durable.Snapshot{salesSnap},
		FactCol:   0,
		DimSnaps:  []*durable.Snapshot{offersSnap},
		DimCol:    0,
		Grouped:   true,
		GroupSide: 0,
		GroupCol:  1,
		Outputs: []CompressedJoinOutput{
			{Header: "region", Kind: JoinOutputGroupKey, Side: 0, Col: 1},
			{Header: "sum_score", Kind: JoinOutputSum, Side: 0, Col: 5},
		},
		Workers: 1,
	})
	if err != nil || !handled || !cur.Next() {
		t.Fatalf("f64 weighted join failed: handled=%v err=%v", handled, err)
	}
	var want float64
	for range 64 * 6 {
		want += 0.1
	}
	got, _ := cur.Cell(1).Float64()
	if math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("end-to-end 0.1*(64*6) got=%.17g (0x%x) want=%.17g (0x%x)",
			got, math.Float64bits(got), want, math.Float64bits(want))
	}
}

func TestCompressedTelemetryHonesty(t *testing.T) {
	// 1. Sparse decode (len(sel) <= 256, no residual) reports FullColumnsDecoded == 0;
	//    wide decode (len(sel) > 256) reports FullColumnsDecoded > 0.
	const rows = 1024
	spec := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "v", Type: columnbatch.TypeInt64},
	}
	path := filepath.Join(t.TempDir(), "telemetry.vjc")
	tbl, f := openExecTestTable(t, path, spec)
	defer func() { _ = tbl.Close(); _ = f.Close() }()
	var wb columnbatch.WideBatch
	wb.ResetSchema(spec...)
	nw := columnbatch.NullWords(rows)
	for ci := range spec {
		wb.Cols[ci].Nulls = make([]uint64, nw)
		wb.Cols[ci].Rows = rows
		wb.Cols[ci].I64 = make([]int64, rows)
	}
	wb.Rows = rows
	rks := make([][]byte, rows)
	for r := range rows {
		rk := make([]byte, 8)
		binary.BigEndian.PutUint64(rk, uint64(r+1))
		rks[r] = rk
		// Non-monotonic bijection forces EncDeltaFOR mode 0 (plain FOR) for FilterInt64Range.
		wb.Cols[0].I64[r] = int64((r * 37) % rows)
		// Force EncRaw/non-FOR for v so fallback decodes v when direct agg declines.
		x := uint64(r+1) * 0x9e3779b97f4a7c15
		wb.Cols[1].I64[r] = int64((x ^ (x >> 30)) & 0x0000ffffffffffff)
	}
	if err := tbl.PutColumnarWideBatch(rks, &wb, nil, nil); err != nil {
		t.Fatalf("put: %v", err)
	}
	snap := new(durable.Snapshot)
	if err := tbl.SnapshotInto(snap); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	defer snap.Close()

	schema := &ColumnarSchema{Columns: []string{"id", "v"}, Types: []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeInt64}}
	var ex Exec
	defer ex.Release()
	ex.Options.Workers = 1

	qSparse, err := PrepareStatement(`SELECT id, v FROM t WHERE id >= 0 AND id < 16`)
	if err != nil {
		t.Fatal(err)
	}
	cur, err := qSparse.RunInto(&ex, FromFileColumnar(snap, schema), nil)
	if err != nil {
		t.Fatal(err)
	}
	for cur.Next() {
	}
	if cs := ex.ColumnarCompressedStats(); cs.FullColumnsDecoded != 0 {
		t.Fatalf("sparse projection expected FullColumnsDecoded==0, got %+v", cs)
	}

	qWide, err := PrepareStatement(`SELECT id, v FROM t WHERE id >= 0 AND id < 600`)
	if err != nil {
		t.Fatal(err)
	}
	cur, err = qWide.RunInto(&ex, FromFileColumnar(snap, schema), nil)
	if err != nil {
		t.Fatal(err)
	}
	for cur.Next() {
	}
	if cs := ex.ColumnarCompressedStats(); cs.FullColumnsDecoded == 0 {
		t.Fatalf("wide projection expected FullColumnsDecoded>0, got %+v", cs)
	}

	// 2. Non-dictionary dim build key reports FullColumnsDecoded > 0 honestly.
	sales, _ := makePipelineSalesData(64, false)
	uniqueOffers := make([]pipelineOfferRow, 64)
	for i := range uniqueOffers {
		// 64 unique long strings encourage EncPlain/EncFSST rather than EncDict.
		uniqueOffers[i] = pipelineOfferRow{
			sku:    fmt.Sprintf("unique-non-dict-sku-%04d-payload-%08x", i, uint64(i)*2654435761),
			active: true,
		}
	}
	salesSnap, closeSales := makePipelineSalesSnap(t, "tel_sales", sales)
	defer closeSales()
	dimSnap, closeDim := makePipelineOffersSnap(t, "tel_dim", uniqueOffers)
	defer closeDim()
	var dimVS columnbatch.VerifiedStripe
	var cSc CompressedExecScratch
	defer cSc.Release()
	var dimEnc columnbatch.Encoding
	_ = dimSnap.ScanColumnarRawStripesInto(&cSc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		st, err := v.MaterializeStripeInto(cSc.stripeBuf)
		if err != nil {
			return err
		}
		if err := columnbatch.OpenVerifiedStripe(st, &dimVS); err != nil {
			return err
		}
		dimEnc = dimVS.ColEncoding(0)
		return nil
	})
	cur, handled, err := CompressedDictEquiJoinInto(&ex, CompressedJoinSpec{
		JoinMode:  columnbatch.JoinInner,
		FactSnaps: []*durable.Snapshot{salesSnap},
		FactCol:   0,
		DimSnaps:  []*durable.Snapshot{dimSnap},
		DimCol:    0,
		Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		Workers:   1,
	})
	if err != nil || !handled {
		t.Fatalf("dim telemetry join failed: handled=%v err=%v", handled, err)
	}
	for cur.Next() {
	}
	cs := ex.ColumnarCompressedStats()
	if dimEnc != columnbatch.EncDict && dimEnc != columnbatch.EncRLE && dimEnc != columnbatch.EncConst {
		if cs.FullColumnsDecoded == 0 {
			t.Fatalf("non-dict dim (enc=%v) expected FullColumnsDecoded>0, got %+v", dimEnc, cs)
		}
	}
}

func TestEncodedJoinWarmZeroAllocs(t *testing.T) {
	sales, offers := makePipelineSalesData(1024, false)
	salesSnap, closeSales := makePipelineSalesSnap(t, "zalloc_sales", sales)
	defer closeSales()
	offersSnap, closeOffers := makePipelineOffersSnap(t, "zalloc_offers", offers)
	defer closeOffers()

	specs := []struct {
		name string
		spec CompressedJoinSpec
	}{
		{
			name: "ungrouped_count",
			spec: CompressedJoinSpec{
				JoinMode:  columnbatch.JoinInner,
				FactSnaps: []*durable.Snapshot{salesSnap},
				FactCol:   0,
				DimSnaps:  []*durable.Snapshot{offersSnap},
				DimCol:    0,
				Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
				Workers:   1,
			},
		},
		{
			name: "grouped_join_key",
			spec: CompressedJoinSpec{
				JoinMode:  columnbatch.JoinInner,
				FactSnaps: []*durable.Snapshot{salesSnap},
				FactCol:   0,
				DimSnaps:  []*durable.Snapshot{offersSnap},
				DimCol:    0,
				Grouped:   true,
				GroupSide: 0,
				GroupCol:  0,
				Outputs: []CompressedJoinOutput{
					{Header: "sku", Kind: JoinOutputGroupKey, Side: 0, Col: 0},
					{Header: "cnt", Kind: JoinOutputCountStar},
				},
				Workers: 1,
			},
		},
		{
			name: "fused_weighted_group_agg",
			spec: CompressedJoinSpec{
				JoinMode:  columnbatch.JoinInner,
				FactSnaps: []*durable.Snapshot{salesSnap},
				FactCol:   0,
				DimSnaps:  []*durable.Snapshot{offersSnap},
				DimCol:    0,
				Grouped:   true,
				GroupSide: 0,
				GroupCol:  1,
				Outputs: []CompressedJoinOutput{
					{Header: "region", Kind: JoinOutputGroupKey, Side: 0, Col: 1},
					{Header: "cnt", Kind: JoinOutputCountStar},
					{Header: "sum_c", Kind: JoinOutputSum, Side: 0, Col: 4},
					{Header: "min_c", Kind: JoinOutputMin, Side: 0, Col: 4},
					{Header: "max_c", Kind: JoinOutputMax, Side: 0, Col: 4},
				},
				Workers: 1,
			},
		},
	}

	for _, tc := range specs {
		t.Run(tc.name, func(t *testing.T) {
			var ex Exec
			defer ex.Release()
			cur, ok, err := CompressedDictEquiJoinInto(&ex, tc.spec)
			if err != nil || !ok {
				t.Fatalf("warmup failed: ok=%v err=%v", ok, err)
			}
			for cur.Next() {
			}
			allocs := testing.AllocsPerRun(50, func() {
				c, ok, err := CompressedDictEquiJoinInto(&ex, tc.spec)
				if err != nil || !ok {
					t.Fatalf("join failed: ok=%v err=%v", ok, err)
				}
				for c.Next() {
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm allocs=%.2f want 0", tc.name, allocs)
			}
		})
	}
}

func TestSparseDictTranslationEvaluatesOnlyTouched(t *testing.T) {
	const rows = 4096
	const nSKUs = 512
	spec := []columnbatch.ColSpec{
		{Name: "sku", Type: columnbatch.TypeBytes},
		{Name: "id", Type: columnbatch.TypeInt64},
	}
	factPath := filepath.Join(t.TempDir(), "sparse_fact.vjc")
	factTbl, factF := openExecTestTable(t, factPath, spec)
	defer func() { _ = factTbl.Close(); _ = factF.Close() }()
	var wb columnbatch.WideBatch
	wb.ResetSchema(spec...)
	nw := columnbatch.NullWords(rows)
	for ci := range spec {
		wb.Cols[ci].Nulls = make([]uint64, nw)
		wb.Cols[ci].Rows = rows
	}
	wb.Cols[0].Refs = make([]uint64, rows)
	wb.Cols[1].I64 = make([]int64, rows)
	wb.Rows = rows
	rks := make([][]byte, rows)
	for r := range rows {
		rk := make([]byte, 8)
		binary.BigEndian.PutUint64(rk, uint64(r+1))
		rks[r] = rk
		// Non-monotonic bijection onto 0..4095 forces EncDeltaFOR mode 0 (plain FOR).
		id := int64((uint64(r) * 2654435761) & (rows - 1))
		sku := fmt.Sprintf("sku-%03d", id%nSKUs)
		off := len(wb.Cols[0].Arena)
		wb.Cols[0].Arena = append(wb.Cols[0].Arena, sku...)
		wb.Cols[0].Refs[r] = columnbatch.PackRef(off, len(sku))
		wb.Cols[1].I64[r] = id
	}
	if err := factTbl.PutColumnarWideBatch(rks, &wb, nil, nil); err != nil {
		t.Fatalf("put fact: %v", err)
	}
	factSnap := new(durable.Snapshot)
	if err := factTbl.SnapshotInto(factSnap); err != nil {
		t.Fatalf("snap fact: %v", err)
	}
	defer factSnap.Close()

	offers := make([]pipelineOfferRow, 32)
	for i := range offers {
		offers[i] = pipelineOfferRow{sku: fmt.Sprintf("sku-%03d", i), active: true}
	}
	dimSnap, closeDim := makePipelineOffersSnap(t, "sparse_dim", offers)
	defer closeDim()

	var ex Exec
	defer ex.Release()
	cur, handled, err := CompressedDictEquiJoinInto(&ex, CompressedJoinSpec{
		JoinMode:  columnbatch.JoinInner,
		FactSnaps: []*durable.Snapshot{factSnap},
		FactCol:   0,
		FactPreds: []CompressedPredicate{{Kind: PredInt64Range, Col: 1, LoI64: 0, HiI64: 15, HasLo: true, HasHi: true}},
		DimSnaps:  []*durable.Snapshot{dimSnap},
		DimCol:    0,
		Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		Workers:   1,
	})
	if err != nil || !handled || !cur.Next() {
		t.Fatalf("sparse dict join failed: handled=%v err=%v", handled, err)
	}
	cnt, _ := cur.Cell(0).Int64()
	if cnt != 16 {
		t.Fatalf("count got=%d want 16", cnt)
	}
	cs := ex.ColumnarCompressedStats()
	if cs.DictEntriesEvaluated == 0 || cs.DictEntriesEvaluated > 16 {
		t.Fatalf("expected DictEntriesEvaluated in [1,16], got %+v", cs)
	}
}

func BenchmarkWeightedFusedJoin(b *testing.B) {
	var tb testing.T
	sales, offers := makePipelineSalesData(65536, false)
	salesSnap, closeSales := makePipelineSalesSnap(&tb, "bwfused_sales", sales)
	defer closeSales()
	offersSnap, closeOffers := makePipelineOffersSnap(&tb, "bwfused_offers", offers)
	defer closeOffers()

	spec := CompressedJoinSpec{
		JoinMode:  columnbatch.JoinInner,
		FactSnaps: []*durable.Snapshot{salesSnap},
		FactCol:   0,
		DimSnaps:  []*durable.Snapshot{offersSnap},
		DimCol:    0,
		Grouped:   true,
		GroupSide: 0,
		GroupCol:  1,
		Outputs: []CompressedJoinOutput{
			{Header: "region", Kind: JoinOutputGroupKey, Side: 0, Col: 1},
			{Header: "cnt", Kind: JoinOutputCountStar},
			{Header: "sum_c", Kind: JoinOutputSum, Side: 0, Col: 4},
			{Header: "min_c", Kind: JoinOutputMin, Side: 0, Col: 4},
			{Header: "max_c", Kind: JoinOutputMax, Side: 0, Col: 4},
		},
		Workers: 1,
	}
	var ex Exec
	defer ex.Release()
	cur, ok, err := CompressedDictEquiJoinInto(&ex, spec)
	if err != nil || !ok {
		b.Fatalf("warmup: ok=%v err=%v", ok, err)
	}
	for cur.Next() {
	}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		c, ok, err := CompressedDictEquiJoinInto(&ex, spec)
		if err != nil || !ok {
			b.Fatalf("join: ok=%v err=%v", ok, err)
		}
		for c.Next() {
		}
	}
}

func makeDoDAndALPSnap(t testing.TB, name string, rows int, includeNaN bool) (*durable.Snapshot, []int64, []float64, func()) {
	t.Helper()
	spec := []columnbatch.ColSpec{
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "lat", Type: columnbatch.TypeFloat64},
		{Name: "grp", Type: columnbatch.TypeBytes},
	}
	path := filepath.Join(t.TempDir(), name+".vjc")
	tbl, f := openExecTestTable(t, path, spec)
	var wb columnbatch.WideBatch
	wb.ResetSchema(spec...)
	nw := columnbatch.NullWords(rows)
	for ci := range spec {
		wb.Cols[ci].Nulls = make([]uint64, nw)
		wb.Cols[ci].Rows = rows
	}
	tsVals := make([]int64, rows)
	latVals := make([]float64, rows)
	wb.Cols[0].I64 = tsVals
	wb.Cols[1].F64 = latVals
	wb.Cols[2].Refs = make([]uint64, rows)
	wb.Rows = rows
	rks := make([][]byte, rows)
	grps := []string{"a", "b", "c", "d"}
	for r := range rows {
		rk := make([]byte, 8)
		binary.BigEndian.PutUint64(rk, uint64(r+1))
		rks[r] = rk
		// Periodic large jump forces EncDoD over DeltaFOR.
		tsVals[r] = int64(1_700_000_000) + int64(r)*1000 + int64(r/64)*1_000_000
		if includeNaN && r == 17 {
			latVals[r] = math.NaN()
		} else {
			latVals[r] = float64(1000 + (r*73)%400)
		}
		g := grps[r%len(grps)]
		off := len(wb.Cols[2].Arena)
		wb.Cols[2].Arena = append(wb.Cols[2].Arena, g...)
		wb.Cols[2].Refs[r] = columnbatch.PackRef(off, len(g))
	}
	if err := tbl.PutColumnarWideBatch(rks, &wb, nil, nil); err != nil {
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
	return snap, tsVals, latVals, func() {
		snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

func TestWave4NullNotInAndNeFilters(t *testing.T) {
	sales, _ := makePipelineSalesData(512, false)
	snap, closeSnap := makePipelineSalesSnap(t, "w4_filters", sales)
	defer closeSnap()
	schema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBool, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}

	var ex Exec
	defer ex.Release()
	ex.Options.Workers = 1

	cases := []struct {
		name string
		sql  string
		want func(s pipelineSaleRow) bool
	}{
		{
			name: "is_null",
			sql:  `SELECT COUNT(*) FROM sales WHERE sku IS NULL`,
			want: func(s pipelineSaleRow) bool { return s.skuNull },
		},
		{
			name: "is_not_null_and_not_in_bytes",
			sql:  `SELECT COUNT(*) FROM sales WHERE sku IS NOT NULL AND status NOT IN ('pending', 'refunded') AND region != 'ap-south'`,
			want: func(s pipelineSaleRow) bool {
				return !s.skuNull && !s.regionNull && s.status != "pending" && s.status != "refunded" && s.region != "ap-south"
			},
		},
		{
			name: "int64_not_in_and_ne",
			sql:  `SELECT COUNT(*) FROM sales WHERE cents IS NOT NULL AND cents NOT IN (100, 200) AND active != false`,
			want: func(s pipelineSaleRow) bool {
				return !s.centsNull && s.cents != 100 && s.cents != 200 && s.active
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wantCnt int64
			for _, s := range sales {
				if tc.want(s) {
					wantCnt++
				}
			}
			q, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			cur, err := q.RunInto(&ex, FromFileColumnar(snap, schema), nil)
			if err != nil || !cur.Next() {
				t.Fatalf("run: err=%v", err)
			}
			got, _ := cur.Cell(0).Int64()
			if got != wantCnt {
				t.Fatalf("got=%d want=%d", got, wantCnt)
			}
			if cs := ex.ColumnarCompressedStats(); cs.FullColumnsDecoded != 0 {
				t.Fatalf("expected FullColumnsDecoded==0, got %+v", cs)
			}
		})
	}
}

func TestWave4DirectScalarAggDoDAndFloat64(t *testing.T) {
	const rows = 512
	snap, tsVals, latVals, closeSnap := makeDoDAndALPSnap(t, "w4_dod_alp", rows, false)
	defer closeSnap()
	schema := &ColumnarSchema{
		Columns: []string{"ts", "lat", "grp"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBytes},
	}
	var wantTsMin, wantTsMax, wantTsSum int64
	var wantLatMin, wantLatMax, wantLatSum float64
	for i := range rows {
		v := tsVals[i]
		fv := latVals[i]
		wantTsSum += v
		wantLatSum += fv
		if i == 0 {
			wantTsMin, wantTsMax = v, v
			wantLatMin, wantLatMax = fv, fv
		} else {
			wantTsMin = min(wantTsMin, v)
			wantTsMax = max(wantTsMax, v)
			wantLatMin = min(wantLatMin, fv)
			wantLatMax = max(wantLatMax, fv)
		}
	}

	var ex Exec
	defer ex.Release()
	ex.Options.Workers = 1

	// 1. Header-only EncDoD MIN/MAX/COUNT (0 unpacked, 0 full decode).
	qDoDHdr, err := PrepareStatement(`SELECT COUNT(ts), MIN(ts), MAX(ts) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	cur, err := qDoDHdr.RunInto(&ex, FromFileColumnar(snap, schema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("dod header agg: err=%v", err)
	}
	cnt, _ := cur.Cell(0).Int64()
	mn, _ := cur.Cell(1).Int64()
	mx, _ := cur.Cell(2).Int64()
	if cnt != rows || mn != wantTsMin || mx != wantTsMax {
		t.Fatalf("dod hdr got=(%d,%d,%d) want=(%d,%d,%d)", cnt, mn, mx, rows, wantTsMin, wantTsMax)
	}
	if cs := ex.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.NumericValuesUnpacked != 0 || cs.FullColumnsDecoded != 0 {
		t.Fatalf("expected header-only DoD direct agg, got %+v", cs)
	}

	// 2. EncDoD SUM.
	qDoDSum, err := PrepareStatement(`SELECT SUM(ts) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	cur, err = qDoDSum.RunInto(&ex, FromFileColumnar(snap, schema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("dod sum: err=%v", err)
	}
	if got, _ := cur.Cell(0).Int64(); got != wantTsSum {
		t.Fatalf("dod sum got=%d want=%d", got, wantTsSum)
	}
	if cs := ex.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
		t.Fatalf("expected direct DoD sum, got %+v", cs)
	}

	// 3. EncALP exp==0 exact float64 SUM/MIN/MAX/AVG.
	qALP, err := PrepareStatement(`SELECT COUNT(lat), SUM(lat), MIN(lat), MAX(lat), AVG(lat) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	cur, err = qALP.RunInto(&ex, FromFileColumnar(snap, schema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("alp agg: err=%v", err)
	}
	gSum, _ := cur.Cell(1).Float64()
	gMin, _ := cur.Cell(2).Float64()
	gMax, _ := cur.Cell(3).Float64()
	gAvg, _ := cur.Cell(4).Float64()
	if gSum != wantLatSum || gMin != wantLatMin || gMax != wantLatMax || gAvg != wantLatSum/rows {
		t.Fatalf("alp got=(%v,%v,%v,%v) want=(%v,%v,%v,%v)", gSum, gMin, gMax, gAvg, wantLatSum, wantLatMin, wantLatMax, wantLatSum/rows)
	}
	if cs := ex.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
		t.Fatalf("expected direct ALP agg, got %+v", cs)
	}

	// 4. PG NaN ordering for float64 MIN/MAX (NaN > all non-NaN).
	nanSnap, _, _, closeNaN := makeDoDAndALPSnap(t, "w4_alp_nan", rows, true)
	defer closeNaN()
	qNaN, err := PrepareStatement(`SELECT MIN(lat), MAX(lat) FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	cur, err = qNaN.RunInto(&ex, FromFileColumnar(nanSnap, schema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("alp nan agg: err=%v", err)
	}
	nMin, _ := cur.Cell(0).Float64()
	nMax, _ := cur.Cell(1).Float64()
	if math.IsNaN(nMin) || nMin != wantLatMin || !math.IsNaN(nMax) {
		t.Fatalf("PG NaN min/max got=(%v,%v) want=(%v,NaN)", nMin, nMax, wantLatMin)
	}
	if cs := ex.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
		t.Fatalf("expected direct ALP NaN minmax, got %+v", cs)
	}
}

func TestWave4CompressedDictSemiAntiJoin(t *testing.T) {
	sales, _ := makePipelineSalesData(512, false)
	// Dict-encoded dim table (64 rows repeating 4 SKUs, with NULL and duplicate active keys).
	offers := make([]pipelineOfferRow, 64)
	dSKUs := []string{"sku-a", "sku-b", "sku-c", "sku-d"}
	activeSet := map[string]bool{}
	for i := range offers {
		if i%17 == 0 {
			offers[i] = pipelineOfferRow{skuNull: true, active: true}
			continue
		}
		sku := dSKUs[i%len(dSKUs)]
		act := sku == "sku-a" || sku == "sku-b" || sku == "sku-d"
		offers[i] = pipelineOfferRow{sku: sku, active: act}
		if act {
			activeSet[sku] = true
		}
	}
	salesSnap, closeSales := makePipelineSalesSnap(t, "w4_sa_sales", sales)
	defer closeSales()
	dimSnap, closeDim := makePipelineOffersSnap(t, "w4_sa_dim", offers)
	defer closeDim()

	for _, mode := range []columnbatch.JoinMode{columnbatch.JoinSemi, columnbatch.JoinAnti} {
		label := "semi"
		if mode == columnbatch.JoinAnti {
			label = "anti"
		}
		t.Run(label, func(t *testing.T) {
			type gAgg struct {
				cnt, sum, mn, mx int64
				has              bool
			}
			want := map[string]*gAgg{}
			var wantTotal int64
			for _, s := range sales {
				if s.status != "paid" && s.status != "settled" {
					continue
				}
				inDim := !s.skuNull && activeSet[s.sku]
				if (mode == columnbatch.JoinSemi && !inDim) || (mode == columnbatch.JoinAnti && inDim) {
					continue
				}
				wantTotal++
				k := "<NULL>"
				if !s.regionNull {
					k = s.region
				}
				g := want[k]
				if g == nil {
					g = &gAgg{}
					want[k] = g
				}
				g.cnt++
				if !s.centsNull {
					g.sum += s.cents
					if !g.has {
						g.mn, g.mx, g.has = s.cents, s.cents, true
					} else {
						g.mn = min(g.mn, s.cents)
						g.mx = max(g.mx, s.cents)
					}
				}
			}

			var ex Exec
			defer ex.Release()
			// Ungrouped COUNT(*)
			cntSpec := CompressedJoinSpec{
				JoinMode:  mode,
				FactSnaps: []*durable.Snapshot{salesSnap},
				FactCol:   0,
				FactPreds: []CompressedPredicate{{Kind: PredBytesIn, Col: 2, BytesIn: [][]byte{[]byte("paid"), []byte("settled")}}},
				DimSnaps:  []*durable.Snapshot{dimSnap},
				DimCol:    0,
				DimPreds:  []CompressedPredicate{{Kind: PredBoolEq, Col: 1, BoolVal: true}},
				Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
				Workers:   1,
			}
			cur, ok, err := CompressedDictEquiJoinInto(&ex, cntSpec)
			if err != nil || !ok || !cur.Next() {
				t.Fatalf("%s count failed: ok=%v err=%v", label, ok, err)
			}
			if got, _ := cur.Cell(0).Int64(); got != wantTotal {
				t.Fatalf("%s count got=%d want=%d", label, got, wantTotal)
			}
			if cs := ex.ColumnarCompressedStats(); ex.Stats.JoinPairs != 0 || cs.FactStringsExpanded != 0 || cs.JoinFreqFastPath == 0 || cs.FullColumnsDecoded != 0 {
				t.Fatalf("%s count bad telemetry: stats=%+v cs=%+v", label, ex.Stats, cs)
			}
			if allocs := testing.AllocsPerRun(50, func() {
				c, ok, err := CompressedDictEquiJoinInto(&ex, cntSpec)
				if err != nil || !ok {
					t.Fatalf("%s warm count err=%v", label, err)
				}
				for c.Next() {
				}
			}); allocs != 0 {
				t.Fatalf("%s count warm allocs=%.2f want 0", label, allocs)
			}

			// Grouped SUM/MIN/MAX
			grpSpec := cntSpec
			grpSpec.Grouped = true
			grpSpec.GroupSide = 0
			grpSpec.GroupCol = 1
			grpSpec.Outputs = []CompressedJoinOutput{
				{Header: "region", Kind: JoinOutputGroupKey, Side: 0, Col: 1},
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum_c", Kind: JoinOutputSum, Side: 0, Col: 4},
				{Header: "min_c", Kind: JoinOutputMin, Side: 0, Col: 4},
				{Header: "max_c", Kind: JoinOutputMax, Side: 0, Col: 4},
			}
			cur, ok, err = CompressedDictEquiJoinInto(&ex, grpSpec)
			if err != nil || !ok {
				t.Fatalf("%s grp failed: ok=%v err=%v", label, ok, err)
			}
			seen := 0
			for cur.Next() {
				seen++
				k := "<NULL>"
				if !cur.Cell(0).IsNull() {
					k = cur.Cell(0).text
				}
				w := want[k]
				if w == nil {
					t.Fatalf("%s unexpected group %q", label, k)
				}
				gc, _ := cur.Cell(1).Int64()
				gs, _ := cur.Cell(2).Int64()
				gmn, _ := cur.Cell(3).Int64()
				gmx, _ := cur.Cell(4).Int64()
				if gc != w.cnt || gs != w.sum || (w.has && (gmn != w.mn || gmx != w.mx)) {
					t.Fatalf("%s group %q got=(%d,%d,%d,%d) want=%+v", label, k, gc, gs, gmn, gmx, *w)
				}
			}
			if seen != len(want) {
				t.Fatalf("%s groups got=%d want=%d", label, seen, len(want))
			}
			if cs := ex.ColumnarCompressedStats(); ex.Stats.JoinPairs != 0 || cs.FactStringsExpanded != 0 || cs.JoinFreqFastPath == 0 || cs.FullColumnsDecoded != 0 {
				t.Fatalf("%s grp bad telemetry: stats=%+v cs=%+v", label, ex.Stats, cs)
			}
		})
	}
}

func TestAdaptiveStripeCostModel(t *testing.T) {
	if !shouldSparseDecode(4096, 32) || !shouldSparseDecode(4096, 256) || shouldSparseDecode(4096, 2000) || shouldSparseDecode(4096, 0) {
		t.Fatal("shouldSparseDecode boundary mismatch")
	}
	if !shouldSparseDictTranslate(10, 100) || shouldSparseDictTranslate(60, 100) {
		t.Fatal("shouldSparseDictTranslate boundary mismatch")
	}

	// Unfiltered EncRLE prefers Direct over JIT with 0 JIT declines.
	rleSnap, closeRLE := makeRLEIntSalesSnap(t, "adaptive_rle", 4096)
	defer closeRLE()
	schema := &ColumnarSchema{
		Columns: []string{"region", "cents"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeInt64},
	}
	q, err := PrepareStatement(`SELECT SUM(cents), MIN(cents), MAX(cents) FROM sales`)
	if err != nil {
		t.Fatal(err)
	}
	var ex Exec
	defer ex.Release()
	ex.Options.Workers = 1
	cur, err := q.RunInto(&ex, FromFileColumnar(rleSnap, schema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("adaptive rle run: err=%v", err)
	}
	cs := ex.ColumnarCompressedStats()
	if cs.DirectEncodedAggStripes == 0 || cs.JITHits != 0 || cs.JITDeclines != 0 || cs.FullColumnsDecoded != 0 {
		t.Fatalf("expected unfiltered RLE to pick Direct with 0 JIT declines, got %+v", cs)
	}
}

func BenchmarkWave4Phase2(b *testing.B) {
	var tb testing.T
	sales, _ := makePipelineSalesData(16384, false)
	offers := make([]pipelineOfferRow, 64)
	dSKUs := []string{"sku-a", "sku-b", "sku-c", "sku-d"}
	for i := range offers {
		offers[i] = pipelineOfferRow{sku: dSKUs[i%len(dSKUs)], active: i%4 != 2}
	}
	salesSnap, closeSales := makePipelineSalesSnap(&tb, "bw4p2_sales", sales)
	defer closeSales()
	dimSnap, closeDim := makePipelineOffersSnap(&tb, "bw4p2_dim", offers)
	defer closeDim()
	schema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBool, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}
	dodSnap, _, _, closeDoD := makeDoDAndALPSnap(&tb, "bw4p2_dod", 16384, false)
	defer closeDoD()
	dodSchema := &ColumnarSchema{
		Columns: []string{"ts", "lat", "grp"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBytes},
	}

	b.Run("DictSemiJoinBytes_16384", func(b *testing.B) {
		var ex Exec
		defer ex.Release()
		spec := CompressedJoinSpec{
			JoinMode:  columnbatch.JoinSemi,
			FactSnaps: []*durable.Snapshot{salesSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    0,
			DimPreds:  []CompressedPredicate{{Kind: PredBoolEq, Col: 1, BoolVal: true}},
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
			Workers:   1,
		}
		_, _, _ = CompressedDictEquiJoinInto(&ex, spec)
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			c, _, _ := CompressedDictEquiJoinInto(&ex, spec)
			for c.Next() {
			}
		}
	})

	b.Run("DictAntiJoinBytes_16384", func(b *testing.B) {
		var ex Exec
		defer ex.Release()
		spec := CompressedJoinSpec{
			JoinMode:  columnbatch.JoinAnti,
			FactSnaps: []*durable.Snapshot{salesSnap},
			FactCol:   0,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    0,
			DimPreds:  []CompressedPredicate{{Kind: PredBoolEq, Col: 1, BoolVal: true}},
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
			Workers:   1,
		}
		_, _, _ = CompressedDictEquiJoinInto(&ex, spec)
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			c, _, _ := CompressedDictEquiJoinInto(&ex, spec)
			for c.Next() {
			}
		}
	})

	b.Run("FilterIsNotNullAndNotIn_16384", func(b *testing.B) {
		q, err := PrepareStatement(`SELECT COUNT(*) FROM sales WHERE sku IS NOT NULL AND status NOT IN ('pending', 'refunded') AND region != 'ap-south'`)
		if err != nil {
			b.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		_, _ = q.RunInto(&ex, FromFileColumnar(salesSnap, schema), nil)
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			c, _ := q.RunInto(&ex, FromFileColumnar(salesSnap, schema), nil)
			for c.Next() {
			}
		}
	})

	b.Run("DirectAggDoDHeaderOnly_16384", func(b *testing.B) {
		q, err := PrepareStatement(`SELECT COUNT(ts), MIN(ts), MAX(ts) FROM t`)
		if err != nil {
			b.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		_, _ = q.RunInto(&ex, FromFileColumnar(dodSnap, dodSchema), nil)
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			c, _ := q.RunInto(&ex, FromFileColumnar(dodSnap, dodSchema), nil)
			for c.Next() {
			}
		}
	})
}

func TestCompressedExecutionWarmZeroAllocs(t *testing.T) {
	rleSnap, closeRLE := makeRLEIntSalesSnap(t, "zalloc_rle", 16384)
	defer closeRLE()
	rleSchema := &ColumnarSchema{
		Columns: []string{"region", "cents"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeInt64},
	}
	sales, _ := makePipelineSalesData(16384, false)
	salesSnap, closeSales := makePipelineSalesSnap(t, "zalloc_sales", sales)
	defer closeSales()
	salesSchema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBool, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}
	dodSnap, _, _, closeDoD := makeDoDAndALPSnap(t, "zalloc_dod", 16384, false)
	defer closeDoD()
	dodSchema := &ColumnarSchema{
		Columns: []string{"ts", "lat", "grp"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBytes},
	}
	tkSnap, tkSchema, _, closeTK := makeTopKTestSnap(t, "zalloc_tk", 16384)
	defer closeTK()

	cases := []struct {
		name   string
		snap   *durable.Snapshot
		schema *ColumnarSchema
		sql    string
	}{
		{"RLE_ScalarAgg", rleSnap, rleSchema, `SELECT COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales`},
		{"RLE_FusedGroupBy", rleSnap, rleSchema, `SELECT region, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region`},
		{"Dict_DeltaFOR_FusedGroupBy", salesSnap, salesSchema, `SELECT region, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region`},
		{"DoD_HeaderOnly", dodSnap, dodSchema, `SELECT COUNT(ts), MIN(ts), MAX(ts) FROM t`},
		{"Filter_IsNotNull_NotIn_Ne", salesSnap, salesSchema, `SELECT COUNT(*) FROM sales WHERE sku IS NOT NULL AND status NOT IN ('pending', 'refunded') AND region != 'ap-south'`},
		{"TopK_Filtered_DeltaFOR", tkSnap, tkSchema, `SELECT id, score_for, payload FROM t WHERE status = 'paid' ORDER BY score_for DESC LIMIT 10`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			var ex Exec
			defer ex.Release()
			ex.Options.Workers = 1
			// Warmup.
			cur, err := q.RunInto(&ex, FromFileColumnar(tc.snap, tc.schema), nil)
			if err != nil {
				t.Fatal(err)
			}
			for cur.Next() {
			}
			cs := ex.ColumnarCompressedStats()
			if cs.FullColumnsDecoded != 0 {
				t.Fatalf("expected FullColumnsDecoded==0, got %+v", cs)
			}
			allocs := testing.AllocsPerRun(50, func() {
				c, rerr := q.RunInto(&ex, FromFileColumnar(tc.snap, tc.schema), nil)
				if rerr != nil {
					t.Fatal(rerr)
				}
				for c.Next() {
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/op warm (want 0)", tc.name, allocs)
			}
		})
	}
}

func BenchmarkEncodedGroupByFused(b *testing.B) {
	var tb testing.T
	sales, _ := makePipelineSalesData(16384, false)
	salesSnap, closeSales := makePipelineSalesSnap(&tb, "begrp_fused", sales)
	defer closeSales()
	schema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBool, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}
	b.Run("DictRegion_DeltaFOR_MultiAgg_16384", func(b *testing.B) {
		q, err := PrepareStatement(`SELECT region, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region`)
		if err != nil {
			b.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		if _, err := q.RunInto(&ex, FromFileColumnar(salesSnap, schema), nil); err != nil {
			b.Fatal(err)
		}
		if cs := ex.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
			b.Fatalf("expected fused dict group by, got %+v", cs)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, err := q.RunInto(&ex, FromFileColumnar(salesSnap, schema), nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
		}
	})

	// Non-null dense EncDict x EncDeltaFOR exercising fusedGroupDenseDictFOR end-to-end.
	denseSales, _ := makePipelineSalesData(16384, false)
	for i := range denseSales {
		denseSales[i].regionNull = false
		denseSales[i].centsNull = false
		denseSales[i].region = []string{"eu-west", "eu-central", "us-east", "ap-south"}[int((uint64(i)*2654435761)%4)]
		denseSales[i].cents = 100 + int64((uint64(i)*2654435761)%500)
	}
	denseSnap, closeDense := makePipelineSalesSnap(&tb, "begrp_fused_dense", denseSales)
	defer closeDense()
	b.Run("DictRegion_DeltaFOR_Dense_MultiAgg_16384", func(b *testing.B) {
		q, err := PrepareStatement(`SELECT region, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region`)
		if err != nil {
			b.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		if _, err := q.RunInto(&ex, FromFileColumnar(denseSnap, schema), nil); err != nil {
			b.Fatal(err)
		}
		if cs := ex.ColumnarCompressedStats(); cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
			b.Fatalf("expected fused dict dense group by, got %+v", cs)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			cur, err := q.RunInto(&ex, FromFileColumnar(denseSnap, schema), nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
		}
	})
}
