package query

import (
	"errors"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func packOffsetsTest(vals []uint64, bw uint8) []byte {
	if bw == 0 || len(vals) == 0 {
		return nil
	}
	nBytes := (uint64(len(vals))*uint64(bw) + 7) >> 3
	out := make([]byte, nBytes)
	var bitPos uint64
	for _, v := range vals {
		for b := uint8(0); b < bw; b++ {
			if (v>>b)&1 != 0 {
				out[bitPos>>3] |= 1 << (bitPos & 7)
			}
			bitPos++
		}
	}
	return out
}

func makeFORCol(vals []int64, valid []uint64, bw uint8) FusedColInput {
	base := vals[0]
	for i, v := range vals {
		if valid != nil && (valid[i>>6]&(1<<uint(i&63))) == 0 {
			continue
		}
		if v < base {
			base = v
		}
	}
	offs := make([]uint64, len(vals))
	for i, v := range vals {
		if valid != nil && (valid[i>>6]&(1<<uint(i&63))) == 0 {
			continue
		}
		offs[i] = uint64(v - base)
	}
	if bw == 0 {
		var maxOff uint64
		for _, o := range offs {
			if o > maxOff {
				maxOff = o
			}
		}
		for maxOff > 0 {
			bw++
			maxOff >>= 1
		}
	}
	return FusedColInput{
		Enc:      FusedEncFOR,
		Rows:     len(vals),
		Base:     base,
		BitWidth: bw,
		Packed:   packOffsetsTest(offs, bw),
		Valid:    valid,
	}
}

func makeDictCol(vals []int64, valid []uint64, packed bool) FusedColInput {
	dictIdx := make(map[int64]uint32)
	var dict []int64
	codes := make([]uint32, len(vals))
	for i, v := range vals {
		if valid != nil && (valid[i>>6]&(1<<uint(i&63))) == 0 {
			continue
		}
		id, ok := dictIdx[v]
		if !ok {
			id = uint32(len(dict))
			dictIdx[v] = id
			dict = append(dict, v)
		}
		codes[i] = id
	}
	if len(dict) == 0 {
		dict = []int64{0}
	}
	if !packed {
		return FusedColInput{Enc: FusedEncDict, Rows: len(vals), Dict: dict, Codes: codes, Valid: valid}
	}
	var bw uint8 = 1
	for (uint64(1) << bw) < uint64(len(dict)) {
		bw++
	}
	offs := make([]uint64, len(codes))
	for i, c := range codes {
		offs[i] = uint64(c)
	}
	return FusedColInput{Enc: FusedEncDict, Rows: len(vals), Dict: dict, BitWidth: bw, Packed: packOffsetsTest(offs, bw), Valid: valid}
}

// multiPassExecute materializes separate Scan -> Filter -> Project -> Sink
// column slices in RAM/L2 to serve as both the exact reference oracle and the
// unfused baseline for memory-traffic and latency benchmarks.
func multiPassExecute(spec FusedProgramSpec, batch *FusedBatch) (FusedResult, []DirectAggResult, int64) {
	n := batch.Rows
	var bytesTouched int64
	decodeFull := func(col *FusedColInput) ([]int64, []bool) {
		vals := make([]int64, n)
		valids := make([]bool, n)
		var reg [fusedBatchWidth]int64
		var ok [fusedBatchWidth]bool
		cs := newColStream(col)
		for base := 0; base < n; base += fusedBatchWidth {
			ch := min(fusedBatchWidth, n-base)
			_ = cs.decode8(base, ch, &reg, &ok)
			copy(vals[base:base+ch], reg[:ch])
			copy(valids[base:base+ch], ok[:ch])
		}
		bytesTouched += int64(n) * 9 // materialized []int64 + []bool write + read
		return vals, valids
	}

	// Pass 1: Decode referenced columns.
	var colA, colB, colV []int64
	var okA, okB, okV []bool
	if spec.PredA.Op != FusedPredTrue {
		colA, okA = decodeFull(&batch.Cols[spec.PredA.Col])
	}
	if spec.Combiner != FusedCombNone && spec.PredB.Op != FusedPredTrue {
		colB, okB = decodeFull(&batch.Cols[spec.PredB.Col])
	}
	colV, okV = decodeFull(&batch.Cols[spec.ValCol])

	// Pass 2: Filter into selection vector.
	sel := make([]uint32, 0, n)
	for i := 0; i < n; i++ {
		passA := spec.PredA.Op == FusedPredTrue || evalFusedPred(spec.PredA, colA[i], okA[i])
		var pass bool
		switch spec.Combiner {
		case FusedCombNone:
			pass = passA
		case FusedCombAnd:
			passB := spec.PredB.Op == FusedPredTrue || evalFusedPred(spec.PredB, colB[i], okB[i])
			pass = passA && passB
		case FusedCombOr:
			passB := spec.PredB.Op == FusedPredTrue || evalFusedPred(spec.PredB, colB[i], okB[i])
			pass = passA || passB
		}
		if pass {
			sel = append(sel, uint32(i))
		}
	}
	bytesTouched += int64(len(sel)) * 8

	// Pass 3: Project arithmetic expression into materialized slice.
	projVals := make([]int64, len(sel))
	projOK := make([]bool, len(sel))
	for j, row := range sel {
		projOK[j] = okV[row]
		if okV[row] {
			v := colV[row]
			if spec.Arith.Enabled {
				v = v*spec.Arith.Mul + spec.Arith.Add
			}
			projVals[j] = v
		}
	}
	bytesTouched += int64(len(sel)) * 9 * 2

	// Pass 4: Terminal sink.
	res := FusedResult{Matched: uint64(len(sel))}
	switch spec.Sink {
	case FusedSinkScalarAgg:
		var sum int64
		var cntVal uint64
		minV, maxV := int64(math.MaxInt64), int64(math.MinInt64)
		for j := range sel {
			if !projOK[j] {
				continue
			}
			v := projVals[j]
			cntVal++
			sum += v
			minV = min(minV, v)
			maxV = max(maxV, v)
		}
		res.Scalar = FusedScalarAgg{CountAll: uint64(len(sel)), CountVal: cntVal, Sum: sum, HasVal: cntVal > 0}
		if cntVal > 0 {
			res.Scalar.Min, res.Scalar.Max = minV, maxV
		}
		return res, nil, bytesTouched
	case FusedSinkDirectCodeAgg:
		agg := NewDirectCodeAgg(spec.DirectHint)
		for j, row := range sel {
			kNull := batch.GroupValid != nil && (batch.GroupValid[row>>6]&(1<<uint(row&63))) == 0
			agg.AddRow(batch.GroupCodes[row], kNull, projVals[j], !projOK[j])
		}
		return res, agg.EmitSortedInto(nil), bytesTouched
	case FusedSinkTopK:
		var heap []FusedTopKRow
		better := func(a, b FusedTopKRow) bool {
			return spec.TopKOrder.Outranks(a.Value, a.Valid, uint64(a.RowID), b.Value, b.Valid, uint64(b.RowID))
		}
		for j, row := range sel {
			heap, _ = TopKPush(heap, spec.TopKLimit, FusedTopKRow{RowID: row, Valid: projOK[j], Value: projVals[j]}, better)
		}
		res.TopK = TopKDrainInto(nil, heap, better)
		return res, nil, bytesTouched
	}
	return res, nil, bytesTouched
}

func TestFusedSuperopParityAllEncodingsAndSinks(t *testing.T) {
	rng := rand.New(rand.NewSource(20261223))
	for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 513} {
		col0Vals := make([]int64, n)
		col1Vals := make([]int64, n)
		col2Vals := make([]int64, n)
		groupCodes := make([]uint32, n)
		words := (n + 63) >> 6
		valid0 := make([]uint64, words)
		valid1 := make([]uint64, words)
		groupValid := make([]uint64, words)
		for i := 0; i < n; i++ {
			col0Vals[i] = 1000 + int64(rng.Intn(4096))
			col1Vals[i] = int64(rng.Intn(16) * 100)
			col2Vals[i] = int64(rng.Intn(500) - 250)
			groupCodes[i] = uint32(rng.Intn(32))
			if i%5 == 0 {
				groupCodes[i] = uint32(DirectCodeMax + rng.Intn(8)) // trigger Swiss promotion too
			}
			if rng.Intn(10) != 0 {
				valid0[i>>6] |= 1 << uint(i&63)
			}
			if rng.Intn(8) != 0 {
				valid1[i>>6] |= 1 << uint(i&63)
			}
			if rng.Intn(12) != 0 {
				groupValid[i>>6] |= 1 << uint(i&63)
			}
		}
		var batch FusedBatch
		if n == 0 {
			batch = FusedBatch{
				Rows: 0,
				Cols: []FusedColInput{
					{Enc: FusedEncDense, Rows: 0},
					{Enc: FusedEncFOR, Rows: 0},
					{Enc: FusedEncDict, Rows: 0},
				},
			}
		} else {
			batch = FusedBatch{
				Rows: n,
				Cols: []FusedColInput{
					makeFORCol(col0Vals, valid0, 12),
					makeDictCol(col1Vals, valid1, true),
					{Enc: FusedEncDense, Rows: n, Dense: col2Vals, Valid: valid0},
				},
				GroupCodes: groupCodes,
				GroupValid: groupValid,
			}
		}
		specs := []FusedProgramSpec{
			{NumCols: 3, PredA: FusedPred{Col: 0, Op: FusedPredBetween, Lo: 1500, Hi: 3200}, ValCol: 0, Sink: FusedSinkScalarAgg},
			{NumCols: 3, PredA: FusedPred{Col: 0, Op: FusedPredGe, Lo: 2000}, PredB: FusedPred{Col: 1, Op: FusedPredEq, Lo: 400}, Combiner: FusedCombAnd, ValCol: 2, Arith: FusedArithExpr{Enabled: true, Mul: 3, Add: -7}, Sink: FusedSinkScalarAgg},
			{NumCols: 3, PredA: FusedPred{Col: 0, Op: FusedPredLt, Lo: 1400}, PredB: FusedPred{Col: 1, Op: FusedPredNe, Lo: 200}, Combiner: FusedCombOr, ValCol: 2, Arith: FusedArithExpr{Enabled: true, Mul: -2, Add: 11}, Sink: FusedSinkDirectCodeAgg, DirectHint: 64},
			{NumCols: 3, PredA: FusedPred{Col: 0, Op: FusedPredGt, Lo: 1800}, ValCol: 1, Arith: FusedArithExpr{Enabled: true, Mul: 0, Add: 5}, Sink: FusedSinkTopK, TopKLimit: 12, TopKOrder: DefaultRecencyOrder()},
			{NumCols: 3, PredA: FusedPred{Col: 0, Op: FusedPredTrue}, ValCol: 2, Sink: FusedSinkTopK, TopKLimit: 7, TopKOrder: OrderSpec{Desc: false, NullsLast: false, TieBreakAsc: true}},
		}
		var sc FusedVMScratch
		for si, spec := range specs {
			prog, err := CompileFusedProgram(spec)
			if err != nil {
				t.Fatalf("n=%d spec=%d compile: %v", n, si, err)
			}
			got, err := prog.Execute(&batch, &sc)
			if err != nil {
				t.Fatalf("n=%d spec=%d exec: %v", n, si, err)
			}
			want, wantGroups, _ := multiPassExecute(spec, &batch)
			if got.Matched != want.Matched {
				t.Fatalf("n=%d spec=%d matched=%d want=%d", n, si, got.Matched, want.Matched)
			}
			if spec.Sink == FusedSinkScalarAgg && got.Scalar != want.Scalar {
				t.Fatalf("n=%d spec=%d scalar=%+v want=%+v", n, si, got.Scalar, want.Scalar)
			}
			if spec.Sink == FusedSinkDirectCodeAgg {
				gotGroups := sc.GroupAgg.EmitSortedInto(nil)
				if !slices.Equal(gotGroups, wantGroups) {
					t.Fatalf("n=%d spec=%d groups mismatch:\ngot =%v\nwant=%v", n, si, gotGroups, wantGroups)
				}
			}
			if spec.Sink == FusedSinkTopK && !slices.Equal(got.TopK, want.TopK) {
				t.Fatalf("n=%d spec=%d topk mismatch:\ngot =%v\nwant=%v", n, si, got.TopK, want.TopK)
			}
		}
	}
}

func TestFusedFORSingleColAllOpsAndBitwidths(t *testing.T) {
	const n = 257
	for _, bw := range []uint8{0, 1, 3, 5, 7, 8, 12, 16, 23, 32, 64} {
		vals := make([]int64, n)
		base := int64(1_000_000)
		for i := range n {
			if bw == 0 {
				vals[i] = base
			} else if bw == 64 {
				vals[i] = base + int64(uint64(i)*1_000_003)
			} else {
				vals[i] = base + int64(uint64(i*37)&((uint64(1)<<bw)-1))
			}
		}
		col := makeFORCol(vals, nil, bw)
		batch := FusedBatch{Rows: n, Cols: []FusedColInput{col}}
		target := vals[n/2]
		for _, op := range []FusedPredOp{FusedPredTrue, FusedPredEq, FusedPredNe, FusedPredLt, FusedPredLe, FusedPredGt, FusedPredGe, FusedPredBetween} {
			spec := FusedProgramSpec{
				NumCols: 1,
				PredA:   FusedPred{Col: 0, Op: op, Lo: target, Hi: target + 50},
				ValCol:  0,
				Sink:    FusedSinkScalarAgg,
			}
			prog, err := CompileFusedProgram(spec)
			if err != nil {
				t.Fatalf("bw=%d op=%d compile: %v", bw, op, err)
			}
			got, err := prog.Execute(&batch, nil)
			if err != nil {
				t.Fatalf("bw=%d op=%d exec: %v", bw, op, err)
			}
			want, _, _ := multiPassExecute(spec, &batch)
			if got.Scalar != want.Scalar || got.Matched != want.Matched {
				t.Fatalf("bw=%d op=%d got=%+v want=%+v", bw, op, got, want)
			}
		}
	}
}

func TestFusedFailClosedValidation(t *testing.T) {
	if _, err := CompileFusedProgram(FusedProgramSpec{NumCols: 0}); !errors.Is(err, errFusedInvalidSpec) {
		t.Fatalf("expected invalid spec for NumCols=0, got %v", err)
	}
	if _, err := CompileFusedProgram(FusedProgramSpec{NumCols: 1, PredA: FusedPred{Col: 2, Op: FusedPredEq}}); !errors.Is(err, errFusedColOutOfRange) {
		t.Fatalf("expected col out of range, got %v", err)
	}
	prog, err := CompileFusedProgram(FusedProgramSpec{NumCols: 1, PredA: FusedPred{Col: 0, Op: FusedPredGe, Lo: 1}, ValCol: 0})
	if err != nil {
		t.Fatal(err)
	}
	truncFOR := FusedBatch{Rows: 16, Cols: []FusedColInput{{Enc: FusedEncFOR, Rows: 16, BitWidth: 12, Packed: make([]byte, 4)}}}
	if _, err := prog.Execute(&truncFOR, nil); !errors.Is(err, errFusedInvalidBatch) {
		t.Fatalf("expected truncated FOR error, got %v", err)
	}
	badDict := FusedBatch{Rows: 4, Cols: []FusedColInput{{Enc: FusedEncDict, Rows: 4, Dict: []int64{10}, Codes: []uint32{0, 1, 0, 0}}}}
	if _, err := prog.Execute(&badDict, nil); !errors.Is(err, errFusedInvalidBatch) {
		t.Fatalf("expected out-of-range dict code error, got %v", err)
	}
}

func TestFusedSuperopZeroAllocsWarm(t *testing.T) {
	const n = 4096
	vals := make([]int64, n)
	dictVals := make([]int64, n)
	groups := make([]uint32, n)
	for i := range n {
		vals[i] = 1000 + int64(i%2048)
		dictVals[i] = int64((i % 16) * 10)
		groups[i] = uint32(i % 64)
	}
	batch := FusedBatch{
		Rows: n,
		Cols: []FusedColInput{
			makeFORCol(vals, nil, 11),
			makeDictCol(dictVals, nil, true),
			{Enc: FusedEncDense, Rows: n, Dense: vals},
		},
		GroupCodes: groups,
	}
	specs := []struct {
		name string
		spec FusedProgramSpec
	}{
		{"for_scalar_agg", FusedProgramSpec{NumCols: 3, PredA: FusedPred{Col: 0, Op: FusedPredBetween, Lo: 1200, Hi: 2500}, ValCol: 0, Sink: FusedSinkScalarAgg}},
		{"fused_dict_arith_group", FusedProgramSpec{NumCols: 3, PredA: FusedPred{Col: 0, Op: FusedPredGe, Lo: 1400}, PredB: FusedPred{Col: 1, Op: FusedPredLe, Lo: 80}, Combiner: FusedCombAnd, ValCol: 2, Arith: FusedArithExpr{Enabled: true, Mul: 3, Add: 7}, Sink: FusedSinkDirectCodeAgg, DirectHint: 64}},
		{"fused_dense_topk", FusedProgramSpec{NumCols: 3, PredA: FusedPred{Col: 0, Op: FusedPredGt, Lo: 1500}, ValCol: 2, Arith: FusedArithExpr{Enabled: true, Mul: 2, Add: 1}, Sink: FusedSinkTopK, TopKLimit: 20, TopKOrder: DefaultRecencyOrder()}},
	}
	var sc FusedVMScratch
	for _, tc := range specs {
		prog, err := CompileFusedProgram(tc.spec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := prog.Execute(&batch, &sc); err != nil {
			t.Fatal(err)
		}
		allocs := alloctest.PerRun(50, func() {
			if _, err := prog.Execute(&batch, &sc); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkFusedSuperopVsMultiPass(b *testing.B) {
	const n = 65536
	vals := make([]int64, n)
	dictVals := make([]int64, n)
	groups := make([]uint32, n)
	for i := range n {
		vals[i] = 10000 + int64((i*73)%4096)
		dictVals[i] = int64((i % 32) * 100)
		groups[i] = uint32(i % 64)
	}
	batch := FusedBatch{
		Rows: n,
		Cols: []FusedColInput{
			makeFORCol(vals, nil, 12),
			makeDictCol(dictVals, nil, true),
		},
		GroupCodes: groups,
	}
	specScalar := FusedProgramSpec{
		NumCols: 2,
		PredA:   FusedPred{Col: 0, Op: FusedPredBetween, Lo: 11000, Hi: 12000},
		ValCol:  0,
		Sink:    FusedSinkScalarAgg,
	}
	progScalar, _ := CompileFusedProgram(specScalar)
	specGroup := FusedProgramSpec{
		NumCols:    2,
		PredA:      FusedPred{Col: 0, Op: FusedPredBetween, Lo: 11000, Hi: 12500},
		PredB:      FusedPred{Col: 1, Op: FusedPredLe, Lo: 1500},
		Combiner:   FusedCombAnd,
		ValCol:     0,
		Arith:      FusedArithExpr{Enabled: true, Mul: 3, Add: 7},
		Sink:       FusedSinkDirectCodeAgg,
		DirectHint: 64,
	}
	progGroup, _ := CompileFusedProgram(specGroup)

	var sc FusedVMScratch
	_, _, mpBytesScalar := multiPassExecute(specScalar, &batch)
	_, _, mpBytesGroup := multiPassExecute(specGroup, &batch)
	fusedBytesScalar := int64(len(batch.Cols[0].Packed))
	fusedBytesGroup := int64(len(batch.Cols[0].Packed) + len(batch.Cols[1].Packed) + len(batch.GroupCodes)*4)

	b.Run("for_scalar_agg/fused", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(fusedBytesScalar), "bytes_read/op")
		for i := 0; i < b.N; i++ {
			_, _ = progScalar.Execute(&batch, &sc)
		}
	})
	b.Run("for_scalar_agg/multipass", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(mpBytesScalar), "bytes_read/op")
		for i := 0; i < b.N; i++ {
			_, _, _ = multiPassExecute(specScalar, &batch)
		}
	})
	b.Run("for_dict_arith_group/fused", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(fusedBytesGroup), "bytes_read/op")
		for i := 0; i < b.N; i++ {
			_, _ = progGroup.Execute(&batch, &sc)
		}
	})
	b.Run("for_dict_arith_group/multipass", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(mpBytesGroup), "bytes_read/op")
		for i := 0; i < b.N; i++ {
			_, _, _ = multiPassExecute(specGroup, &batch)
		}
	})
	specTopK := FusedProgramSpec{
		NumCols:   2,
		PredA:     FusedPred{Col: 0, Op: FusedPredBetween, Lo: 11000, Hi: 12500},
		ValCol:    0,
		Arith:     FusedArithExpr{Enabled: true, Mul: 3, Add: 7},
		Sink:      FusedSinkTopK,
		TopKLimit: 20,
		TopKOrder: DefaultRecencyOrder(),
	}
	progTopK, _ := CompileFusedProgram(specTopK)
	_, _, mpBytesTopK := multiPassExecute(specTopK, &batch)
	b.Run("for_arith_topk/fused", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(fusedBytesScalar), "bytes_read/op")
		for i := 0; i < b.N; i++ {
			_, _ = progTopK.Execute(&batch, &sc)
		}
	})
	b.Run("for_arith_topk/multipass", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(mpBytesTopK), "bytes_read/op")
		for i := 0; i < b.N; i++ {
			_, _, _ = multiPassExecute(specTopK, &batch)
		}
	})
}
