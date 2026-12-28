package exprjit

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestLane31AARM64NEONExpandedOps(t *testing.T) {
	const n = 259
	var cols [MaxCols][]int64
	cols[0] = make([]int64, n)
	cols[1] = make([]int64, n)
	edge := []int64{math.MinInt64, math.MinInt64 + 1, -1000, -1, 0, 1, 10, 50, 100, 1000, math.MaxInt64 - 1, math.MaxInt64}
	for r := range n {
		if r < len(edge) {
			cols[0][r] = edge[r]
			cols[1][r] = edge[(r+5)%len(edge)]
		} else {
			cols[0][r] = int64((r*73)%500) - 250
			cols[1][r] = int64((r*41)%500) - 250
		}
	}
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	progs := []struct {
		name string
		p    *Program
	}{
		{"lt_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpLt, 0, 1)}}},
		{"le_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpLe, 0, 1)}}},
		{"ge_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpGe, 0, 1)}}},
		{"ne_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpNe, 0, 1)}}},
		{"not_eq_sum", &Program{NumCols: 2, FilterNode: 3, ValueNode: 0, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpEq, 0, 1), Unary(OpNot, 2)}}},
		{"neg_abs_sum", &Program{NumCols: 1, FilterNode: -1, ValueNode: 2, Sink: SinkSumI64, Nodes: []Node{ColRef(0), Unary(OpNeg, 0), Unary(OpAbs, 1)}}},
		{"between_count_4node", &Program{NumCols: 1, FilterNode: 3, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ConstI64(-100), ConstI64(100), Ternary(OpBetween, 0, 1, 2)}}},
		{"between_inverted_count", &Program{NumCols: 1, FilterNode: 3, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ConstI64(100), ConstI64(-100), Ternary(OpBetween, 0, 1, 2)}}},
		{"between_sum_5node", &Program{NumCols: 2, FilterNode: 3, ValueNode: 4, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ConstI64(-50), ConstI64(50), Ternary(OpBetween, 0, 1, 2), ColRef(1)}}},
		// 6-node filtered SinkSumI64 uses dead vf as NEON scratch (zero UMOV stalls).
		{"6node_filtered_sum", &Program{NumCols: 2, FilterNode: 5, ValueNode: 2, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpAdd, 0, 1), ConstI64(0), Binary(OpGt, 2, 3), Unary(OpNot, 4)}}},
		// 6-node between with SinkCount uses vSum as scratch.
		{"between_count_6node", &Program{NumCols: 2, FilterNode: 5, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpAdd, 0, 1), ConstI64(-10), ConstI64(10), Ternary(OpBetween, 2, 3, 4)}}},
	}

	for _, tc := range progs {
		vp, err := VerifyIR(tc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		if !EligibleForARM64NEON(vp) {
			t.Fatalf("%s expected EligibleForARM64NEON", tc.name)
		}
		words, _, err := vp.EmitARM64NEON()
		if err != nil {
			t.Fatalf("%s EmitARM64NEON: %v", tc.name, err)
		}
		if err := VerifyARM64Code(words); err != nil {
			t.Fatalf("%s VerifyARM64Code: %v", tc.name, err)
		}
		cp, err := cache.Compile(tc.p)
		if err != nil {
			t.Fatalf("%s Compile: %v", tc.name, err)
		}
		if !cp.IsNative() {
			t.Fatalf("%s expected native JIT compilation", tc.name)
		}
		for _, rows := range []int{0, 1, 2, 3, 4, 5, 7, 63, 64, 65, n} {
			in := EvalInput{RowCount: rows, Cols: cols}
			var rRef, rJIT EvalResult
			if err := EvalInterpreted(tc.p, &in, &rRef); err != nil {
				t.Fatalf("%s rows=%d interp: %v", tc.name, rows, err)
			}
			if err := cp.Eval(&in, &rJIT); err != nil {
				t.Fatalf("%s rows=%d jit: %v", tc.name, rows, err)
			}
			if rRef != rJIT {
				t.Fatalf("%s rows=%d mismatch: interp=%+v jit=%+v", tc.name, rows, rRef, rJIT)
			}
		}
		cp.Release()
	}
}

func TestLane31AARM64F64NEONExpandedOps(t *testing.T) {
	const n = 131
	var fcols [MaxCols][]float64
	fcols[0] = make([]float64, n)
	fcols[1] = make([]float64, n)
	edge := []float64{math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1), 0, -1.5, 1.5, 42.25}
	for r := range n {
		if r < len(edge) {
			fcols[0][r] = edge[r]
			fcols[1][r] = edge[(r+3)%len(edge)]
		} else {
			fcols[0][r] = float64(r-60) * 0.5
			fcols[1][r] = float64(60-r) * 0.25
		}
	}
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	progs := []struct {
		name string
		p    *Program
	}{
		{"f64_lt_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Lt, 0, 1)}}},
		{"f64_le_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Le, 0, 1)}}},
		{"f64_ne_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Ne, 0, 1)}}},
		{"f64_not_lt_sum", &Program{NumCols: 2, FilterNode: 3, ValueNode: 0, Sink: SinkSumF64, Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Lt, 0, 1), Unary(OpNot, 2)}}},
		{"f64_6node_sum", &Program{NumCols: 2, FilterNode: 5, ValueNode: 2, Sink: SinkSumF64, Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Add, 0, 1), F64Const(0), Binary(OpF64Gt, 2, 3), Unary(OpNot, 4)}}},
	}

	for _, tc := range progs {
		vp, err := VerifyIR(tc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		if !vp.EligibleForARM64F64NEON() {
			t.Fatalf("%s expected EligibleForARM64F64NEON", tc.name)
		}
		words, _, err := vp.EmitARM64F64NEON()
		if err != nil {
			t.Fatalf("%s EmitARM64F64NEON: %v", tc.name, err)
		}
		if err := VerifyARM64Code(words); err != nil {
			t.Fatalf("%s VerifyARM64Code: %v", tc.name, err)
		}
		cp, err := cache.Compile(tc.p)
		if err != nil {
			t.Fatalf("%s Compile: %v", tc.name, err)
		}
		if !cp.IsNative() {
			t.Fatalf("%s expected native JIT compilation", tc.name)
		}
		for _, rows := range []int{0, 1, 2, 3, 4, 5, 65, n} {
			in := EvalInput{RowCount: rows, F64Cols: fcols}
			var rRef, rJIT EvalResult
			if err := EvalInterpreted(tc.p, &in, &rRef); err != nil {
				t.Fatalf("%s rows=%d interp: %v", tc.name, rows, err)
			}
			if err := cp.Eval(&in, &rJIT); err != nil {
				t.Fatalf("%s rows=%d jit: %v", tc.name, rows, err)
			}
			if rRef.Count != rJIT.Count {
				t.Fatalf("%s rows=%d count mismatch: interp=%d jit=%d", tc.name, rows, rRef.Count, rJIT.Count)
			}
			if math.IsNaN(rRef.SumF64) != math.IsNaN(rJIT.SumF64) || (!math.IsNaN(rRef.SumF64) && rRef.SumF64 != rJIT.SumF64) {
				t.Fatalf("%s rows=%d sum mismatch: interp=%v jit=%v", tc.name, rows, rRef.SumF64, rJIT.SumF64)
			}
		}
		cp.Release()
	}
}

func TestLane31AFusedConjunctsAndNoNullProjectBitmask(t *testing.T) {
	const n = 259
	var cols [MaxCols][]int64
	for c := range 3 {
		cols[c] = make([]int64, n)
		for r := range n {
			cols[c][r] = int64((r*53+c*17)%1000) - 500
		}
	}
	cols[0][0], cols[0][1], cols[0][2] = math.MinInt64, math.MaxInt64, 0
	outI := make([]int64, n)
	outM := make([]uint64, (n+63)>>6)
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	// Fused cmp + fused between (large span > 4095) + fused negated between + fused InBitset64.
	progs := []struct {
		name string
		p    *Program
		in   EvalInput
	}{
		{
			"fused_cmp_and_between_large_span",
			&Program{
				NumCols: 3, FilterNode: 9, ValueNode: 0, Sink: SinkSumI64,
				Nodes: []Node{
					ColRef(0), ColRef(1), ColRef(2),
					ConstI64(10), Binary(OpGt, 0, 3),
					ConstI64(-10000), ConstI64(10000), Ternary(OpBetween, 1, 5, 6),
					Binary(OpAnd, 4, 7),
					Binary(OpAnd, 8, 2),
				},
			},
			EvalInput{RowCount: n, Cols: cols},
		},
		{
			"fused_between_full_int64_span",
			&Program{
				NumCols: 2, FilterNode: 6, ValueNode: 0, Sink: SinkSumI64,
				Nodes: []Node{
					ColRef(0), ColRef(1),
					ConstI64(math.MinInt64), ConstI64(math.MaxInt64), Ternary(OpBetween, 0, 2, 3),
					ConstI64(0), Binary(OpGt, 1, 5),
					Binary(OpAnd, 4, 5),
				},
			},
			EvalInput{RowCount: n, Cols: cols},
		},
		{
			"fused_neg_between_and_inbitset64",
			&Program{
				NumCols: 2, FilterNode: 8, ValueNode: -1, Sink: SinkCount,
				Nodes: []Node{
					ColRef(0), ColRef(1),
					ConstI64(-50), ConstI64(50), Ternary(OpBetween, 0, 2, 3), Unary(OpNot, 4),
					InBitset64(1, -20, 0x5555_AAAA_0F0F_F0F0),
					Binary(OpAnd, 5, 6),
					Binary(OpAnd, 7, 5),
				},
			},
			EvalInput{RowCount: n, Cols: cols},
		},
		{
			"nonull_project_i64",
			&Program{
				NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkProjectI64,
				Nodes: []Node{ColRef(0), ColRef(1), Binary(OpAdd, 0, 1)},
			},
			EvalInput{RowCount: n, Cols: cols, OutI64: outI},
		},
		{
			"nonull_filter_bitmask",
			&Program{
				NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkFilterBitmask,
				Nodes: []Node{ColRef(0), ColRef(1), Binary(OpGt, 0, 1)},
			},
			EvalInput{RowCount: n, Cols: cols, OutBitmask: outM},
		},
	}

	// Fix node 8 in fused_between_full_int64_span (index 5 is ConstI64(0), cmp is 6, and is 7).
	progs[1].p.Nodes[7] = Binary(OpAnd, 4, 6)
	progs[1].p.FilterNode = 7
	// Fix node 9 in fused_cmp_and_between_large_span (use ColRef(2) != 0 as bool).
	progs[0].p.Nodes[9] = Binary(OpAnd, 8, 4)

	for _, tc := range progs {
		vp, err := VerifyIR(tc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		if _, _, err := vp.EmitARM64NoNull(); err != nil {
			t.Fatalf("%s EmitARM64NoNull: %v", tc.name, err)
		}
		cp, err := cache.Compile(tc.p)
		if err != nil {
			t.Fatalf("%s Compile: %v", tc.name, err)
		}
		if !cp.IsNative() {
			t.Fatalf("%s expected native JIT compilation", tc.name)
		}
		var rRef, rJIT EvalResult
		inRef := tc.in
		inJIT := tc.in
		if tc.p.Sink == SinkProjectI64 {
			refOut := make([]int64, n)
			jitOut := make([]int64, n)
			inRef.OutI64 = refOut
			inJIT.OutI64 = jitOut
			if err := EvalInterpreted(tc.p, &inRef, &rRef); err != nil {
				t.Fatalf("%s interp: %v", tc.name, err)
			}
			if err := cp.Eval(&inJIT, &rJIT); err != nil {
				t.Fatalf("%s jit: %v", tc.name, err)
			}
			for r := range n {
				if refOut[r] != jitOut[r] {
					t.Fatalf("%s row %d mismatch: %d vs %d", tc.name, r, refOut[r], jitOut[r])
				}
			}
		} else if tc.p.Sink == SinkFilterBitmask {
			refM := make([]uint64, (n+63)>>6)
			jitM := make([]uint64, (n+63)>>6)
			inRef.OutBitmask = refM
			inJIT.OutBitmask = jitM
			if err := EvalInterpreted(tc.p, &inRef, &rRef); err != nil {
				t.Fatalf("%s interp: %v", tc.name, err)
			}
			if err := cp.Eval(&inJIT, &rJIT); err != nil {
				t.Fatalf("%s jit: %v", tc.name, err)
			}
			for w := range refM {
				if refM[w] != jitM[w] {
					t.Fatalf("%s word %d mismatch: %x vs %x", tc.name, w, refM[w], jitM[w])
				}
			}
		} else {
			if err := EvalInterpreted(tc.p, &inRef, &rRef); err != nil {
				t.Fatalf("%s interp: %v", tc.name, err)
			}
			if err := cp.Eval(&inJIT, &rJIT); err != nil {
				t.Fatalf("%s jit: %v", tc.name, err)
			}
		}
		if rRef != rJIT {
			t.Fatalf("%s result mismatch: interp=%+v jit=%+v", tc.name, rRef, rJIT)
		}
		cp.Release()
	}
}

func TestLane31AOptimizeRangeAndStrengthReduction(t *testing.T) {
	// x > 9 AND x < 101 -> OpBetween(x, 10, 100)
	p := &Program{
		NumCols: 1, FilterNode: 5, ValueNode: -1, Sink: SinkCount,
		Nodes: []Node{ColRef(0), ConstI64(9), Binary(OpGt, 0, 1), ConstI64(101), Binary(OpLt, 0, 3), Binary(OpAnd, 2, 4)},
	}
	opt, err := Optimize(p)
	if err != nil {
		t.Fatalf("Optimize: %v", err)
	}
	if opt.Nodes[opt.FilterNode].Op != OpBetween {
		t.Fatalf("expected OpBetween, got %v (nodes=%+v)", opt.Nodes[opt.FilterNode].Op, opt.Nodes)
	}
	if len(opt.Nodes) != 4 {
		t.Fatalf("expected 4 compacted nodes, got %d", len(opt.Nodes))
	}

	// Non-negative range [0, 1000]: x / 8 -> OpShr, x % 8 -> OpBitAnd.
	divN := Unary(OpDivConst, 0)
	divN.Imm = 8
	pDiv := &Program{NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkSumI64, Nodes: []Node{ColRef(0), divN}}
	vpDiv, err := VerifyIR(pDiv)
	if err != nil {
		t.Fatal(err)
	}
	pDivOpt, status := vpDiv.PartialEval([]ColRange{{Min: 0, Max: 1000, HasNulls: true}})
	if status != BlockAllMatch {
		t.Fatalf("expected BlockAllMatch, got %v", status)
	}
	if pDivOpt.Nodes[pDivOpt.ValueNode].Op != OpShr {
		t.Fatalf("expected OpShr, got %v", pDivOpt.Nodes[pDivOpt.ValueNode].Op)
	}

	modN := Unary(OpModConst, 0)
	modN.Imm = 8
	pMod := &Program{NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkSumI64, Nodes: []Node{ColRef(0), modN}}
	vpMod, err := VerifyIR(pMod)
	if err != nil {
		t.Fatal(err)
	}
	pModOpt, _ := vpMod.PartialEval([]ColRange{{Min: 0, Max: 1000, HasNulls: false}})
	if pModOpt.Nodes[pModOpt.ValueNode].Op != OpBitAnd {
		t.Fatalf("expected OpBitAnd, got %v", pModOpt.Nodes[pModOpt.ValueNode].Op)
	}

	// Contradictory predicate with NULLs stays BlockSkip without dropping NULL safety.
	pImp := &Program{
		NumCols: 1, FilterNode: 5, ValueNode: -1, Sink: SinkCount,
		Nodes: []Node{ColRef(0), ConstI64(100), Binary(OpGt, 0, 1), ConstI64(50), Binary(OpLt, 0, 3), Binary(OpAnd, 2, 4)},
	}
	vpImp, err := VerifyIR(pImp)
	if err != nil {
		t.Fatal(err)
	}
	_, stImp := vpImp.PartialEval([]ColRange{{Min: 0, Max: 1000, HasNulls: true}})
	if stImp != BlockSkip {
		t.Fatalf("expected BlockSkip for x > 100 AND x < 50, got %v", stImp)
	}
}

func TestLane31AHashSameColZeroAllocs(t *testing.T) {
	const n = 256
	vals := make([]int64, n)
	for i := range n {
		vals[i] = int64(i % 17)
	}
	p := &Program{
		NumCols: 1, FilterNode: -1, ValueNode: 0, GroupCol: 0, MaxGroups: 64, Sink: SinkHashGroupSum,
		Nodes: []Node{ColRef(0)},
	}
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()
	cp, err := cache.Compile(p)
	if err != nil {
		t.Fatal(err)
	}
	if !cp.IsNative() {
		t.Fatal("expected native JIT compilation")
	}
	defer cp.Release()

	var cols [MaxCols][]int64
	cols[0] = vals
	in := EvalInput{
		RowCount:   n,
		Cols:       cols,
		HashKeys:   make([]int64, 64),
		HashSums:   make([]int64, 64),
		HashCounts: make([]uint64, 64),
	}
	var rRef, rJIT EvalResult
	refIn := in
	refIn.HashKeys = make([]int64, 64)
	refIn.HashSums = make([]int64, 64)
	refIn.HashCounts = make([]uint64, 64)
	if err := EvalInterpreted(p, &refIn, &rRef); err != nil {
		t.Fatal(err)
	}
	if err := cp.Eval(&in, &rJIT); err != nil {
		t.Fatal(err)
	}
	if rRef != rJIT {
		t.Fatalf("hash same-col mismatch: interp=%+v jit=%+v", rRef, rJIT)
	}
	allocs := testing.AllocsPerRun(50, func() {
		clear(in.HashCounts)
		var r EvalResult
		if err := cp.Eval(&in, &r); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op, got %v", allocs)
	}
}

func BenchmarkLane31ANEONAndFused(b *testing.B) {
	const n = 1_000_000
	d8 := make([]byte, n)
	d16 := make([]byte, n*2)
	c0 := make([]int64, n)
	c1 := make([]int64, n)
	f0 := make([]float64, n)
	f1 := make([]float64, n)
	for i := range n {
		v := uint8((i * 37) & 0xFF)
		d8[i] = v
		binary.LittleEndian.PutUint16(d16[i*2:], uint16((i*251)&0xFFFF))
		c0[i] = int64((i*73)%500) - 250
		c1[i] = int64((i*41)%500) - 250
		f0[i] = float64(c0[i]) * 0.5
		f1[i] = float64(c1[i]) * 0.25
	}
	col8 := PackedCol{Width: 8, Data: d8}
	col16 := PackedCol{Width: 16, Data: d16}

	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	cp8Ne, err := CompilePacked(PackedQuery{Width: 8, Op: OpNe, C0: 42, Sink: SinkCount})
	if err != nil {
		b.Fatal(err)
	}
	defer cp8Ne.Release()
	cp8Range0, err := CompilePacked(PackedQuery{Width: 8, Op: OpBetween, C0: 0, C1: 100, Sink: SinkCount})
	if err != nil {
		b.Fatal(err)
	}
	defer cp8Range0.Release()
	cp16Ne, err := CompilePacked(PackedQuery{Width: 16, Op: OpNe, C0: 1234, Sink: SinkCount})
	if err != nil {
		b.Fatal(err)
	}
	defer cp16Ne.Release()

	b.Run("packed_u8_ne_1M", func(b *testing.B) {
		var r EvalResult
		for b.Loop() {
			r = EvalResult{}
			_ = cp8Ne.Eval(col8, n, 0, nil, &r)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("packed_u8_range0_1M", func(b *testing.B) {
		var r EvalResult
		for b.Loop() {
			r = EvalResult{}
			_ = cp8Range0.Eval(col8, n, 0, nil, &r)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("packed_u16_ne_1M", func(b *testing.B) {
		var r EvalResult
		for b.Loop() {
			r = EvalResult{}
			_ = cp16Ne.Eval(col16, n, 0, nil, &r)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})

	pLtSum := &Program{
		NumCols: 2, FilterNode: 2, ValueNode: 0, Sink: SinkSumI64,
		Nodes: []Node{ColRef(0), ColRef(1), Binary(OpLt, 0, 1)},
	}
	cpLtSum, err := cache.Compile(pLtSum)
	if err != nil {
		b.Fatal(err)
	}
	defer cpLtSum.Release()
	inI := EvalInput{RowCount: n, Cols: [MaxCols][]int64{c0, c1}}
	b.Run("i64_neon_lt_sum_1M", func(b *testing.B) {
		var r EvalResult
		for b.Loop() {
			r = EvalResult{}
			_ = cpLtSum.Eval(&inI, &r)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})

	pF64LtSum := &Program{
		NumCols: 2, FilterNode: 2, ValueNode: 0, Sink: SinkSumF64,
		Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Lt, 0, 1)},
	}
	cpF64LtSum, err := cache.Compile(pF64LtSum)
	if err != nil {
		b.Fatal(err)
	}
	defer cpF64LtSum.Release()
	inF := EvalInput{RowCount: n, F64Cols: [MaxCols][]float64{f0, f1}}
	b.Run("f64_neon_lt_sum_1M", func(b *testing.B) {
		var r EvalResult
		for b.Loop() {
			r = EvalResult{}
			_ = cpF64LtSum.Eval(&inF, &r)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})

	pFused := &Program{
		NumCols: 2, FilterNode: 7, ValueNode: 0, Sink: SinkSumI64,
		Nodes: []Node{
			ColRef(0), ColRef(1),
			ConstI64(-100), ConstI64(100), Ternary(OpBetween, 0, 2, 3),
			ConstI64(0), Binary(OpGt, 1, 5),
			Binary(OpAnd, 4, 6),
		},
	}
	cpFused, err := cache.Compile(pFused)
	if err != nil {
		b.Fatal(err)
	}
	defer cpFused.Release()
	b.Run("fused_conjunct_between_sum_1M", func(b *testing.B) {
		var r EvalResult
		for b.Loop() {
			r = EvalResult{}
			_ = cpFused.Eval(&inI, &r)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
}

func TestWave51NEONAndNoNullExpandedOps(t *testing.T) {
	const n = 259
	var cols [MaxCols][]int64
	edge := []int64{math.MinInt64, math.MinInt64 + 1, -100, -1, 0, 1, 7, 42, 100, math.MaxInt64 - 1, math.MaxInt64}
	for c := range 4 {
		cols[c] = make([]int64, n)
		for r := range n {
			if r < len(edge) {
				cols[c][r] = edge[(r+c*3)%len(edge)]
			} else {
				cols[c][r] = int64((r*73+c*31)%500) - 250
			}
		}
	}
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	neonProgs := []struct {
		name string
		p    *Program
	}{
		{"distinct_count_inverted", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)}}},
		{"ne_count_inverted", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpNe, 0, 1)}}},
		{"distinct_sum", &Program{NumCols: 2, FilterNode: 2, ValueNode: 0, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)}}},
		{"coalesce_sum", &Program{NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpCoalesce, 0, 1)}}},
		{"isnull_count", &Program{NumCols: 1, FilterNode: 1, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), Unary(OpIsNull, 0)}}},
		{"isnotnull_count", &Program{NumCols: 1, FilterNode: 1, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), Unary(OpIsNotNull, 0)}}},
		{"prefix_eq_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpPrefixEq, 0, 1)}}},
		{"prefix_lt_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpPrefixLt, 0, 1)}}},
		{"four_col_sum", &Program{NumCols: 4, FilterNode: -1, ValueNode: 6, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), ColRef(2), ColRef(3), Binary(OpAdd, 0, 1), Binary(OpAdd, 2, 3), Binary(OpAdd, 4, 5)}}},
	}

	for _, tc := range neonProgs {
		vp, err := VerifyIR(tc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		if !EligibleForARM64NEON(vp) {
			t.Fatalf("%s expected EligibleForARM64NEON", tc.name)
		}
		words, _, err := vp.EmitARM64NEON()
		if err != nil {
			t.Fatalf("%s EmitARM64NEON: %v", tc.name, err)
		}
		if err := VerifyARM64Code(words); err != nil {
			t.Fatalf("%s VerifyARM64Code: %v", tc.name, err)
		}
		cp, err := cache.Compile(tc.p)
		if err != nil {
			t.Fatalf("%s Compile: %v", tc.name, err)
		}
		if !cp.IsNative() {
			t.Fatalf("%s expected native JIT", tc.name)
		}
		for _, rows := range []int{0, 1, 2, 3, 4, 5, 7, 63, 64, 65, n} {
			in := EvalInput{RowCount: rows, Cols: cols}
			var rRef, rJIT EvalResult
			if err := EvalInterpreted(tc.p, &in, &rRef); err != nil {
				t.Fatalf("%s rows=%d interp: %v", tc.name, rows, err)
			}
			if err := cp.Eval(&in, &rJIT); err != nil {
				t.Fatalf("%s rows=%d jit: %v", tc.name, rows, err)
			}
			if rRef != rJIT {
				t.Fatalf("%s rows=%d mismatch: interp=%+v jit=%+v", tc.name, rows, rRef, rJIT)
			}
		}
		cp.Release()
	}

	// Test hoisted GroupMins/GroupMaxs path and between lo==0 / lo==hi conjunct guards.
	grpCols := cols
	for r := range n {
		if r%11 == 0 {
			grpCols[2][r] = -1 // OOB
		} else if r%13 == 0 {
			grpCols[2][r] = 64 // OOB
		} else {
			grpCols[2][r] = int64(r % 16)
		}
	}
	pGrpMM := &Program{
		NumCols: 3, FilterNode: 3, ValueNode: 0, GroupCol: 2, MaxGroups: 64, Sink: SinkGroupMinMaxSumCount,
		Nodes: []Node{ColRef(0), ColRef(1), ConstI64(0), Binary(OpGt, 1, 2)},
	}
	cpGrpMM, err := cache.Compile(pGrpMM)
	if err != nil {
		t.Fatal(err)
	}
	defer cpGrpMM.Release()
	gSumA, gCntA, gMinA, gMaxA := make([]int64, 64), make([]uint64, 64), make([]int64, 64), make([]int64, 64)
	gSumB, gCntB, gMinB, gMaxB := make([]int64, 64), make([]uint64, 64), make([]int64, 64), make([]int64, 64)
	inA := EvalInput{RowCount: n, Cols: grpCols, GroupSums: gSumA, GroupCounts: gCntA, GroupMins: gMinA, GroupMaxs: gMaxA}
	inB := EvalInput{RowCount: n, Cols: grpCols, GroupSums: gSumB, GroupCounts: gCntB, GroupMins: gMinB, GroupMaxs: gMaxB}
	var resA, resB EvalResult
	if err := EvalInterpreted(pGrpMM, &inA, &resA); err != nil {
		t.Fatal(err)
	}
	if err := cpGrpMM.Eval(&inB, &resB); err != nil {
		t.Fatal(err)
	}
	if resA != resB {
		t.Fatalf("GroupMinMaxSumCount result mismatch: %+v vs %+v", resA, resB)
	}
	for g := range 64 {
		if gCntA[g] != gCntB[g] || gSumA[g] != gSumB[g] || (gCntA[g] > 0 && (gMinA[g] != gMinB[g] || gMaxA[g] != gMaxB[g])) {
			t.Fatalf("GroupMinMaxSumCount group %d mismatch", g)
		}
	}

	betweenGuards := []struct {
		name string
		p    *Program
	}{
		{"between_lo_zero_and_eq", &Program{
			NumCols: 2, FilterNode: 8, ValueNode: -1, Sink: SinkCount,
			Nodes: []Node{
				ColRef(0), ColRef(1),
				ConstI64(0), ConstI64(50), Ternary(OpBetween, 0, 2, 3),
				ConstI64(7), ConstI64(7), Ternary(OpBetween, 1, 5, 6),
				Binary(OpAnd, 4, 7),
			},
		}},
		{"between_neg_eq_and_lo_zero", &Program{
			NumCols: 2, FilterNode: 9, ValueNode: -1, Sink: SinkCount,
			Nodes: []Node{
				ColRef(0), ColRef(1),
				ConstI64(0), ConstI64(50), Ternary(OpBetween, 0, 2, 3),
				ConstI64(7), ConstI64(7), Ternary(OpBetween, 1, 5, 6), Unary(OpNot, 7),
				Binary(OpAnd, 4, 8),
			},
		}},
	}
	for _, tc := range betweenGuards {
		vp, err := VerifyIR(tc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		if _, _, err := vp.EmitARM64NoNull(); err != nil {
			t.Fatalf("%s EmitARM64NoNull: %v", tc.name, err)
		}
		cp, err := cache.Compile(tc.p)
		if err != nil {
			t.Fatalf("%s Compile: %v", tc.name, err)
		}
		var rRef, rJIT EvalResult
		in := EvalInput{RowCount: n, Cols: cols}
		if err := EvalInterpreted(tc.p, &in, &rRef); err != nil {
			t.Fatalf("%s interp: %v", tc.name, err)
		}
		if err := cp.Eval(&in, &rJIT); err != nil {
			t.Fatalf("%s jit: %v", tc.name, err)
		}
		if rRef != rJIT {
			t.Fatalf("%s mismatch: interp=%+v jit=%+v", tc.name, rRef, rJIT)
		}
		cp.Release()
	}

	// Verify u16 packed NEON with > 2x 65536-row outer chunks plus scalar tail.
	const pn = 131_079
	d16 := make([]byte, pn*2)
	for i := range pn {
		binary.LittleEndian.PutUint16(d16[i*2:], uint16((i*251)&0xFFFF))
	}
	col16 := PackedCol{Width: 16, Data: d16}
	for _, pq := range []PackedQuery{
		{Width: 16, Op: OpEq, C0: 1234, Sink: SinkCount},
		{Width: 16, Op: OpNe, C0: 1234, Sink: SinkCount},
		{Width: 16, Op: OpBetween, C0: 100, C1: 40000, Sink: SinkCount},
	} {
		cp, err := CompilePacked(pq)
		if err != nil {
			t.Fatalf("CompilePacked %+v: %v", pq, err)
		}
		var rRef, rJIT EvalResult
		if err := EvalPackedFallback(pq, col16, pn, 0, nil, &rRef); err != nil {
			t.Fatalf("packed fallback %+v: %v", pq, err)
		}
		if err := cp.Eval(col16, pn, 0, nil, &rJIT); err != nil {
			t.Fatalf("packed jit %+v: %v", pq, err)
		}
		if rRef != rJIT {
			t.Fatalf("packed %+v mismatch: want=%+v got=%+v", pq, rRef, rJIT)
		}
		cp.Release()
	}
}
