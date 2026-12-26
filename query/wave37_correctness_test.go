package query

import (
	"math"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

func TestColumnarDecimalAvgGroundTruth(t *testing.T) {
	var w Workspace
	var r Result
	w.aggregateBudget.begin(NoByteLimit)

	col := columnbatch.Column{
		Name:  "price",
		Type:  columnbatch.TypeDecimal,
		Scale: 2,
		Rows:  2,
		I64:   []int64{1000, 2000}, // 10.00, 20.00 -> SUM=30.00, AVG=15.00
	}

	var sumSt columnarAggState
	sumSt.reset(aggSum)
	if !accumulateColumnarBatchAgg(&sumSt, &col, nil, false) {
		t.Fatalf("accumulateColumnarBatchAgg(SUM) unexpectedly declined")
	}
	sumCell, err := finalizeColumnarAggCell(&sumSt, &w, &r)
	if err != nil {
		t.Fatalf("finalizeColumnarAggCell(SUM): %v", err)
	}
	if string(sumCell.raw) != "30.00" {
		t.Fatalf("SUM(DECIMAL(p,2)) = %q, want %q", sumCell.raw, "30.00")
	}

	var avgSt columnarAggState
	avgSt.reset(aggAvg)
	if !accumulateColumnarBatchAgg(&avgSt, &col, nil, false) {
		t.Fatalf("accumulateColumnarBatchAgg(AVG) unexpectedly declined")
	}
	avgCell, err := finalizeColumnarAggCell(&avgSt, &w, &r)
	if err != nil {
		t.Fatalf("finalizeColumnarAggCell(AVG): %v", err)
	}
	if got, want := string(avgCell.raw), "15.0000000000000000"; got != want {
		t.Fatalf("AVG(DECIMAL(p,2)) = %q, want %q", got, want)
	}
	if f, ok := avgCell.Float64(); !ok || f != 15.0 {
		t.Fatalf("AVG(DECIMAL(p,2)).Float64() = (%v, %v), want (15, true)", f, ok)
	}
}

func TestColumnarFloat64MinMaxNaNAndOverflow(t *testing.T) {
	nan1 := math.Float64frombits(0x7ff8000000000001)
	nan2 := math.Float64frombits(0xfff8000000000002)
	posInf := math.Inf(1)

	cases := []struct {
		name    string
		vals    []float64
		wantMin float64
		wantMax float64
	}{
		{"nan_first", []float64{nan1, 1.0, 2.0}, 1.0, nan1},
		{"nan_last", []float64{1.0, 2.0, nan1}, 1.0, nan1},
		{"nan_middle", []float64{1.0, nan1, 2.0}, 1.0, nan1},
		{"nan_only", []float64{nan1}, nan1, nan1},
		{"inf_and_nan", []float64{posInf, nan2}, posInf, nan2},
		{"nan_and_inf", []float64{nan2, posInf}, posInf, nan2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			col := columnbatch.Column{
				Name: "x",
				Type: columnbatch.TypeFloat64,
				Rows: len(tc.vals),
				F64:  tc.vals,
			}

			// Single-row columnar batch agg.
			var stMin, stMax columnarAggState
			stMin.reset(aggMin)
			stMax.reset(aggMax)
			if !accumulateColumnarBatchAgg(&stMin, &col, nil, false) || !accumulateColumnarBatchAgg(&stMax, &col, nil, false) {
				t.Fatalf("accumulateColumnarBatchAgg declined")
			}
			assertFloatEqualPG(t, "batch MIN", stMin.minF64, tc.wantMin)
			assertFloatEqualPG(t, "batch MAX", stMax.maxF64, tc.wantMax)

			// Grouped agg op path.
			batch := &columnbatch.Batch{Rows: len(tc.vals), Cols: []columnbatch.Column{col}}
			aggs := make([]columnarAggState, 2)
			aggs[0].reset(aggMin)
			aggs[1].reset(aggMax)
			ops := []columnarAggOp{
				{code: aggOpMinMaxF64, aggIdx: 0, colSlot: 0, colType: columnbatch.TypeFloat64},
				{code: aggOpMinMaxF64, aggIdx: 1, colSlot: 0, colType: columnbatch.TypeFloat64},
			}
			for r := range len(tc.vals) {
				if !applyColumnarAggOps(aggs, ops, batch, r) {
					t.Fatalf("applyColumnarAggOps declined")
				}
			}
			assertFloatEqualPG(t, "group MIN", aggs[0].minF64, tc.wantMin)
			assertFloatEqualPG(t, "group MAX", aggs[1].maxF64, tc.wantMax)

			// Join agg row path.
			var jMin, jMax columnarAggState
			jMin.reset(aggMin)
			jMax.reset(aggMax)
			for r := range len(tc.vals) {
				if !accumulateJoinRowAgg(&jMin, JoinOutputMin, &col, r) || !accumulateJoinRowAgg(&jMax, JoinOutputMax, &col, r) {
					t.Fatalf("accumulateJoinRowAgg declined")
				}
			}
			assertFloatEqualPG(t, "join MIN", jMin.minF64, tc.wantMin)
			assertFloatEqualPG(t, "join MAX", jMax.maxF64, tc.wantMax)
		})
	}

	// Parallel merge order independence for NaN.
	a := columnarAggState{kind: aggMin, colType: columnbatch.TypeFloat64, hasExtreme: true, count: 1, minF64: 1.0, maxF64: 1.0}
	b := columnarAggState{kind: aggMin, colType: columnbatch.TypeFloat64, hasExtreme: true, count: 1, minF64: nan1, maxF64: nan1}
	aCopy, bCopy := a, b
	if !mergeColumnarAggState(&aCopy, &bCopy) {
		t.Fatalf("mergeColumnarAggState(finite, NaN) declined")
	}
	assertFloatEqualPG(t, "merge(finite, NaN).min", aCopy.minF64, 1.0)
	assertFloatEqualPG(t, "merge(finite, NaN).max", aCopy.maxF64, nan1)

	aCopy, bCopy = a, b
	if !mergeColumnarAggState(&bCopy, &aCopy) {
		t.Fatalf("mergeColumnarAggState(NaN, finite) declined")
	}
	assertFloatEqualPG(t, "merge(NaN, finite).min", bCopy.minF64, 1.0)
	assertFloatEqualPG(t, "merge(NaN, finite).max", bCopy.maxF64, nan1)

	// Time-bucket merge order independence for NaN + finite overflow rejection.
	tbFinite := columnbatch.TimeBucketAggState{ColType: columnbatch.TypeFloat64, Count: 1, SumF64: 1e308, MinF64: 2.0, MaxF64: 2.0, HasExtreme: true}
	tbNaN := columnbatch.TimeBucketAggState{ColType: columnbatch.TypeFloat64, Count: 1, MinF64: nan2, MaxF64: nan2, HasExtreme: true}
	m1 := tbFinite
	if !mergeTBAggState(&m1, &tbNaN, columnbatch.TimeBucketAggMin) {
		t.Fatalf("mergeTBAggState(Min) declined")
	}
	assertFloatEqualPG(t, "tb merge(finite, NaN).min", m1.MinF64, 2.0)
	assertFloatEqualPG(t, "tb merge(finite, NaN).max", m1.MaxF64, nan2)
	tbSumDst := tbFinite
	tbSumSrc := tbFinite
	if mergeTBAggState(&tbSumDst, &tbSumSrc, columnbatch.TimeBucketAggSum) {
		t.Fatalf("mergeTBAggState(Sum) must decline finite float8 overflow")
	}

	// Finite float8 SUM overflow must decline across batch, merge, group, and join paths.
	ovfCol := columnbatch.Column{
		Name: "x",
		Type: columnbatch.TypeFloat64,
		Rows: 2,
		F64:  []float64{1e308, 1e308},
	}
	var sumBatch columnarAggState
	sumBatch.reset(aggSum)
	if accumulateColumnarBatchAgg(&sumBatch, &ovfCol, nil, false) {
		t.Fatalf("accumulateColumnarBatchAgg(SumFloat64 overflow) must decline")
	}
	sd := columnarAggState{kind: aggSum, colType: columnbatch.TypeFloat64, count: 1, sumF64: 1e308}
	ss := columnarAggState{kind: aggSum, colType: columnbatch.TypeFloat64, count: 1, sumF64: 1e308}
	if mergeColumnarAggState(&sd, &ss) {
		t.Fatalf("mergeColumnarAggState(SumFloat64 overflow) must decline")
	}
	ovfBatch := &columnbatch.Batch{Rows: 2, Cols: []columnbatch.Column{ovfCol}}
	grpAgg := []columnarAggState{{kind: aggSum}}
	grpOp := []columnarAggOp{{code: aggOpSumF64, aggIdx: 0, colSlot: 0, colType: columnbatch.TypeFloat64}}
	if !applyColumnarAggOps(grpAgg, grpOp, ovfBatch, 0) {
		t.Fatalf("applyColumnarAggOps row 0 unexpectedly declined")
	}
	if applyColumnarAggOps(grpAgg, grpOp, ovfBatch, 1) {
		t.Fatalf("applyColumnarAggOps row 1 (float8 overflow) must decline")
	}
	var jSum columnarAggState
	jSum.reset(aggSum)
	if !accumulateJoinRowAgg(&jSum, JoinOutputSum, &ovfCol, 0) {
		t.Fatalf("accumulateJoinRowAgg row 0 unexpectedly declined")
	}
	if accumulateJoinRowAgg(&jSum, JoinOutputSum, &ovfCol, 1) {
		t.Fatalf("accumulateJoinRowAgg row 1 (float8 overflow) must decline")
	}
}

func TestJoinFloat64HashAndCompareNaN(t *testing.T) {
	nan1 := math.Float64frombits(0x7ff8000000000001)
	nan2 := math.Float64frombits(0x7ff8000000000000)
	nan3 := math.Float64frombits(0xfff8000000000001)
	posZero := 0.0
	negZero := math.Copysign(0, -1)

	kv1 := columnarGroupKeyVal{typ: columnbatch.TypeFloat64, f64: nan1}
	kv2 := columnarGroupKeyVal{typ: columnbatch.TypeFloat64, f64: nan2}
	kv3 := columnarGroupKeyVal{typ: columnbatch.TypeFloat64, f64: nan3}
	if !joinKeyEqual(kv1, kv2, nil, nil) || !joinKeyEqual(kv1, kv3, nil, nil) {
		t.Fatalf("expected joinKeyEqual true for distinct NaN bit patterns")
	}
	h1 := hashJoinKeyVal(kv1, nil)
	h2 := hashJoinKeyVal(kv2, nil)
	h3 := hashJoinKeyVal(kv3, nil)
	if h1 != h2 || h1 != h3 {
		t.Fatalf("hashJoinKeyVal mismatch for NaNs: %#x vs %#x vs %#x", h1, h2, h3)
	}

	pz := columnarGroupKeyVal{typ: columnbatch.TypeFloat64, f64: posZero}
	nz := columnarGroupKeyVal{typ: columnbatch.TypeFloat64, f64: negZero}
	if !joinKeyEqual(pz, nz, nil, nil) {
		t.Fatalf("expected joinKeyEqual true for +0.0 and -0.0")
	}
	if hashJoinKeyVal(pz, nil) != hashJoinKeyVal(nz, nil) {
		t.Fatalf("hashJoinKeyVal mismatch for +0.0 vs -0.0")
	}

	// compareResultCells must order NaN > +Inf > finite deterministically and transitively.
	cells := []Cell{
		{kind: TypeNumber, word: math.Float64bits(nan1)},
		{kind: TypeNumber, word: math.Float64bits(math.Inf(1))},
		{kind: TypeNumber, flag: cellInteger, word: uint64(42)},
		{kind: TypeNumber, word: math.Float64bits(-1.5)},
		{kind: TypeNumber, word: math.Float64bits(nan3)},
		nullCell(),
	}
	slices.SortFunc(cells, func(a, b Cell) int {
		return compareResultCells(a, b, false)
	})
	if !math.IsNaN(math.Float64frombits(cells[3].word)) || !math.IsNaN(math.Float64frombits(cells[4].word)) {
		t.Fatalf("expected NaNs immediately before trailing NULL in ASC order, got %+v", cells)
	}
	if math.Float64frombits(cells[2].word) != math.Inf(1) {
		t.Fatalf("expected +Inf before NaN in ASC order, got %+v", cells[2])
	}
	if cells[5].kind != TypeNull {
		t.Fatalf("expected trailing NULL in ASC order, got %+v", cells[5])
	}
}

func TestYannakakisKeySetShrinkGrowNoStaleBits(t *testing.T) {
	var ks yannakakisKeySet
	// Call 1: wide dense span (101 words) with bit set in high word 75 and >25 touched words.
	ks.resetDense(0, 100*64)
	for wi := int64(0); wi < 30; wi++ {
		ks.insertDense(wi * 64)
	}
	staleKey := int64(75 * 64)
	ks.insertDense(staleKey)
	if !ks.containsDense(staleKey) {
		t.Fatalf("expected staleKey to be present after insert")
	}

	// Call 2: smaller dense span (51 words). len(touched)=31 > nWords/2=25 triggers
	// the dense clear path; words >= 51 must also be cleared.
	ks.resetDense(0, 50*64)
	ks.insertDense(0)

	// Call 3: wide dense span again using sparse clear path (len(touched)=1 <= 50).
	ks.resetDense(0, 100*64)
	ks.insertDense(64)
	if ks.containsDense(staleKey) {
		t.Fatalf("stale bit in word 75 survived shrink-then-grow resetDense")
	}
	if !ks.containsDense(64) {
		t.Fatalf("expected newly inserted key 64 to be present")
	}
}

func TestSwissTableAggAddAfterNullOnlyKey(t *testing.T) {
	// SwissInt64Agg: positive and negative updates after a NULL-only key insert.
	ia := NewSwissInt64Agg(16, true)
	ia.AddInt64BatchNullable([]int64{1, 2}, []int64{999, -999}, nil, []uint64{0b11}, nil)
	ia.AddInt64(1, 100)
	ia.AddInt64(2, -100)

	a1, ok := ia.LookupInt64(1)
	if !ok || a1.Count != 2 || a1.ValCount != 1 || a1.Sum != 100 || a1.Min != 100 || a1.Max != 100 {
		t.Fatalf("SwissInt64Agg key 1 after NULL-only insert = %+v (ok=%v), want Count=2 ValCount=1 Sum=Min=Max=100", a1, ok)
	}
	a2, ok := ia.LookupInt64(2)
	if !ok || a2.Count != 2 || a2.ValCount != 1 || a2.Sum != -100 || a2.Min != -100 || a2.Max != -100 {
		t.Fatalf("SwissInt64Agg key 2 after NULL-only insert = %+v (ok=%v), want Count=2 ValCount=1 Sum=Min=Max=-100", a2, ok)
	}

	// SwissBytesAgg: positive and negative updates after a NULL-only key insert.
	ba := NewSwissBytesAgg(16, 8, true)
	data := []byte("ab")
	ends := []uint32{1, 2}
	if err := ba.AddFlatBytesBatchNullable(data, ends, []int64{999, -999}, nil, []uint64{0b11}, nil); err != nil {
		t.Fatalf("AddFlatBytesBatchNullable: %v", err)
	}
	if err := ba.AddBytes([]byte("a"), 100); err != nil {
		t.Fatalf("AddBytes(a): %v", err)
	}
	if err := ba.AddBytes([]byte("b"), -100); err != nil {
		t.Fatalf("AddBytes(b): %v", err)
	}

	b1, ok := ba.LookupBytes([]byte("a"))
	if !ok || b1.Count != 2 || b1.ValCount != 1 || b1.Sum != 100 || b1.Min != 100 || b1.Max != 100 {
		t.Fatalf("SwissBytesAgg key a after NULL-only insert = %+v (ok=%v), want Count=2 ValCount=1 Sum=Min=Max=100", b1, ok)
	}
	b2, ok := ba.LookupBytes([]byte("b"))
	if !ok || b2.Count != 2 || b2.ValCount != 1 || b2.Sum != -100 || b2.Min != -100 || b2.Max != -100 {
		t.Fatalf("SwissBytesAgg key b after NULL-only insert = %+v (ok=%v), want Count=2 ValCount=1 Sum=Min=Max=-100", b2, ok)
	}
}

func assertFloatEqualPG(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.IsNaN(want) {
		if !math.IsNaN(got) {
			t.Fatalf("%s = %v, want NaN", label, got)
		}
		return
	}
	if got != want {
		t.Fatalf("%s = %v, want %v", label, got, want)
	}
}
