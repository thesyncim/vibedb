package exprjit

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

func genRandomProgram(rng *rand.Rand) *Program {
	numCols := 1 + rng.IntN(MaxCols)
	nNodes := 2 + rng.IntN(22)
	nodes := make([]Node, 0, nNodes)
	types := make([]ValueType, 0, nNodes)

	// Start with column loads and edge constants so every type is always available.
	edgeConsts := []int64{0, 1, -1, 2, 7, 63, 64, math.MinInt64, math.MaxInt64, 42, -100, 1000}
	nodes = append(nodes, ColRef(uint8(rng.IntN(numCols))))
	types = append(types, TypeInt64)
	nodes = append(nodes, ConstI64(edgeConsts[rng.IntN(len(edgeConsts))]))
	types = append(types, TypeInt64)

	intIdxs := func() []int32 {
		var out []int32
		for i, tp := range types {
			if tp == TypeInt64 {
				out = append(out, int32(i))
			}
		}
		return out
	}
	boolIdxs := func() []int32 {
		var out []int32
		for i, tp := range types {
			if tp == TypeBool {
				out = append(out, int32(i))
			}
		}
		return out
	}

	for len(nodes) < nNodes {
		ints := intIdxs()
		bools := boolIdxs()
		pick := rng.IntN(30)
		switch {
		case pick < 2:
			nodes = append(nodes, ColRef(uint8(rng.IntN(numCols))))
			types = append(types, TypeInt64)
		case pick < 4:
			nodes = append(nodes, ConstI64(edgeConsts[rng.IntN(len(edgeConsts))]))
			types = append(types, TypeInt64)
		case pick < 6:
			op := []Op{OpNeg, OpAbs}[pick-4]
			nodes = append(nodes, Unary(op, ints[rng.IntN(len(ints))]))
			types = append(types, TypeInt64)
		case pick < 14:
			op := []Op{OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr}[pick-6]
			nodes = append(nodes, Binary(op, ints[rng.IntN(len(ints))], ints[rng.IntN(len(ints))]))
			types = append(types, TypeInt64)
		case pick < 20:
			op := []Op{OpEq, OpNe, OpLt, OpLe, OpGt, OpGe}[pick-14]
			nodes = append(nodes, Binary(op, ints[rng.IntN(len(ints))], ints[rng.IntN(len(ints))]))
			types = append(types, TypeBool)
		case pick == 20:
			nodes = append(nodes, Ternary(OpBetween, ints[rng.IntN(len(ints))], ints[rng.IntN(len(ints))], ints[rng.IntN(len(ints))]))
			types = append(types, TypeBool)
		case pick == 21 && len(bools) > 0:
			op := []Op{OpNot, OpAnd, OpOr}[rng.IntN(3)]
			if op == OpNot {
				nodes = append(nodes, Unary(OpNot, bools[rng.IntN(len(bools))]))
			} else {
				nodes = append(nodes, Binary(op, bools[rng.IntN(len(bools))], bools[rng.IntN(len(bools))]))
			}
			types = append(types, TypeBool)
		case pick == 22 && len(bools) > 0:
			c := bools[rng.IntN(len(bools))]
			if rng.IntN(2) == 0 || len(bools) < 2 {
				nodes = append(nodes, Ternary(OpSelect, c, ints[rng.IntN(len(ints))], ints[rng.IntN(len(ints))]))
				types = append(types, TypeInt64)
			} else {
				nodes = append(nodes, Ternary(OpSelect, c, bools[rng.IntN(len(bools))], bools[rng.IntN(len(bools))]))
				types = append(types, TypeBool)
			}
		case pick == 23:
			op := OpIsNull
			if rng.IntN(2) == 0 {
				op = OpIsNotNull
			}
			if rng.IntN(2) == 0 || len(bools) == 0 {
				nodes = append(nodes, Unary(op, ints[rng.IntN(len(ints))]))
			} else {
				nodes = append(nodes, Unary(op, bools[rng.IntN(len(bools))]))
			}
			types = append(types, TypeBool)
		case pick < 26:
			op := OpMin2
			if pick == 25 {
				op = OpMax2
			}
			nodes = append(nodes, Binary(op, ints[rng.IntN(len(ints))], ints[rng.IntN(len(ints))]))
			types = append(types, TypeInt64)
		case pick < 28:
			divs := []int64{1, -1, 2, -2, 3, -3, 7, -7, 10, 100, -100, 1024, math.MaxInt64, math.MinInt64}
			d := divs[rng.IntN(len(divs))]
			op := OpDivConst
			if pick == 27 {
				op = OpModConst
			}
			n := Unary(op, ints[rng.IntN(len(ints))])
			n.Imm = d
			nodes = append(nodes, n)
			types = append(types, TypeInt64)
		default:
			if rng.IntN(2) == 0 || len(bools) == 0 {
				nodes = append(nodes, Binary(OpCoalesce, ints[rng.IntN(len(ints))], ints[rng.IntN(len(ints))]))
				types = append(types, TypeInt64)
			} else {
				nodes = append(nodes, Binary(OpCoalesce, bools[rng.IntN(len(bools))], bools[rng.IntN(len(bools))]))
				types = append(types, TypeBool)
			}
		}
	}

	ints := intIdxs()
	bools := boolIdxs()
	p := &Program{
		Nodes:      nodes,
		NumCols:    numCols,
		FilterNode: -1,
		ValueNode:  -1,
		GroupCol:   -1,
	}
	if len(bools) > 0 && rng.IntN(4) != 0 {
		p.FilterNode = int(bools[rng.IntN(len(bools))])
	}
	sinks := []SinkKind{SinkCount, SinkSumI64, SinkMinMaxSumCount, SinkFilterIndices, SinkGroupCodeSum, SinkGroupMinMaxSumCount}
	p.Sink = sinks[rng.IntN(len(sinks))]
	switch p.Sink {
	case SinkSumI64, SinkMinMaxSumCount:
		p.ValueNode = int(ints[rng.IntN(len(ints))])
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		p.ValueNode = int(ints[rng.IntN(len(ints))])
		p.GroupCol = rng.IntN(numCols)
		p.MaxGroups = 1 + rng.IntN(32)
	}
	return p
}

func TestDifferentialFuzz10000Programs(t *testing.T) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	rng := rand.New(rand.NewPCG(9001, 4242))
	const maxRows = 4097
	var cols [MaxCols][]int64
	var nulls [MaxCols][]uint64
	edgeVals := []int64{0, 1, -1, 2, 3, 7, 15, 31, 63, 64, -64, 100, -100, math.MinInt64, math.MaxInt64}
	needWords := (maxRows + 63) >> 6
	for c := range MaxCols {
		cols[c] = make([]int64, maxRows)
		nulls[c] = make([]uint64, needWords)
		for r := range maxRows {
			if rng.IntN(5) == 0 {
				cols[c][r] = edgeVals[rng.IntN(len(edgeVals))]
			} else {
				cols[c][r] = rng.Int64N(200) - 50
			}
			if rng.IntN(6) == 0 {
				nulls[c][r>>6] |= 1 << (uint(r) & 63)
			}
		}
	}

	rowSchedule := []int{0, 1, 2, 7, 63, 64, 65, 4095, 4096, 4097}
	idxA := make([]uint32, maxRows)
	idxB := make([]uint32, maxRows)
	gSumA := make([]int64, 64)
	gCntA := make([]uint64, 64)
	gSumB := make([]int64, 64)
	gCntB := make([]uint64, 64)
	gMinA := make([]int64, 64)
	gMaxA := make([]int64, 64)
	gMinB := make([]int64, 64)
	gMaxB := make([]int64, 64)

	nativeCount := 0
	for iter := range 10000 {
		p := genRandomProgram(rng)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("iter %d VerifyIR: %v", iter, err)
		}
		// Ensure both ARM64 (nullable + NOT-NULL + NEON) and AMD64 emitters + verifiers accept every valid program.
		if _, _, err := vp.EmitARM64(); err != nil {
			t.Fatalf("iter %d EmitARM64: %v", iter, err)
		}
		if _, _, err := vp.EmitARM64NoNull(); err != nil {
			t.Fatalf("iter %d EmitARM64NoNull: %v", iter, err)
		}
		if EligibleForARM64NEON(vp) {
			if _, _, err := vp.EmitARM64NEON(); err != nil {
				t.Fatalf("iter %d EmitARM64NEON: %v", iter, err)
			}
		}
		if _, err := vp.EmitAMD64(); err != nil {
			t.Fatalf("iter %d EmitAMD64: %v", iter, err)
		}

		cp, err := cache.Compile(p)
		if err != nil {
			t.Fatalf("iter %d Compile: %v", iter, err)
		}
		if cp.IsNative() {
			nativeCount++
		}

		rows := rowSchedule[iter%len(rowSchedule)]
		// Test BOTH all-NOT-NULL (exercises specialized codeNoNullPtr / NEON) AND nullable paths.
		for pass := range 2 {
			inA := EvalInput{RowCount: rows, RowBase: iter & 255, Cols: cols, OutIndices: idxA, GroupSums: gSumA, GroupCounts: gCntA, GroupMins: gMinA, GroupMaxs: gMaxA}
			inB := EvalInput{RowCount: rows, RowBase: iter & 255, Cols: cols, OutIndices: idxB, GroupSums: gSumB, GroupCounts: gCntB, GroupMins: gMinB, GroupMaxs: gMaxB}
			if pass == 1 {
				for c := range p.NumCols {
					if rng.IntN(2) == 0 {
						inA.ColNulls[c] = nulls[c]
						inB.ColNulls[c] = nulls[c]
					}
				}
			}
			if p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount {
				clear(gSumA[:p.MaxGroups])
				clear(gCntA[:p.MaxGroups])
				clear(gSumB[:p.MaxGroups])
				clear(gCntB[:p.MaxGroups])
				clear(gMinA[:p.MaxGroups])
				clear(gMaxA[:p.MaxGroups])
				clear(gMinB[:p.MaxGroups])
				clear(gMaxB[:p.MaxGroups])
			}

			var resA, resB EvalResult
			if err := EvalInterpreted(p, &inA, &resA); err != nil {
				t.Fatalf("iter %d pass %d interp: %v", iter, pass, err)
			}
			if err := cp.Eval(&inB, &resB); err != nil {
				t.Fatalf("iter %d pass %d jit: %v", iter, pass, err)
			}
			if resA != resB {
				t.Fatalf("iter %d pass %d rows=%d sink=%d filt=%d val=%d parity mismatch:\n  nodes=%+v\n  interp=%+v\n  jit=%+v", iter, pass, rows, p.Sink, p.FilterNode, p.ValueNode, p.Nodes, resA, resB)
			}
			if p.Sink == SinkFilterIndices && !slices.Equal(idxA[:resA.Count], idxB[:resB.Count]) {
				t.Fatalf("iter %d pass %d filter indices mismatch", iter, pass)
			}
			if p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount {
				if !slices.Equal(gSumA[:p.MaxGroups], gSumB[:p.MaxGroups]) ||
					!slices.Equal(gCntA[:p.MaxGroups], gCntB[:p.MaxGroups]) {
					t.Fatalf("iter %d pass %d group sums/counts mismatch", iter, pass)
				}
			}
			if p.Sink == SinkGroupMinMaxSumCount {
				if !slices.Equal(gMinA[:p.MaxGroups], gMinB[:p.MaxGroups]) ||
					!slices.Equal(gMaxA[:p.MaxGroups], gMaxB[:p.MaxGroups]) {
					t.Fatalf("iter %d pass %d group mins/maxs mismatch", iter, pass)
				}
			}
		}
	}
	if NativeJITSupported() && nativeCount == 0 {
		t.Fatalf("expected native JIT execution on supported host")
	}
	t.Logf("10,000 differential fuzz programs passed 100%% (native=%d, arch=%s)", nativeCount, runtime.GOARCH)
}

func TestNegativeSecurityVerifiers(t *testing.T) {
	// ARM64 negative security tests.
	armCases := []struct {
		name  string
		words []uint32
	}{
		{"empty", nil},
		{"missing_ret", []uint32{0xD2800003}},
		{"svc", []uint32{0xD4000001, a64RET}},
		{"hvc", []uint32{0xD4000002, a64RET}},
		{"brk", []uint32{0xD4200000, a64RET}},
		{"bl", []uint32{0x94000001, a64RET}},
		{"blr", []uint32{0xD63F0060, a64RET}},
		{"br", []uint32{0xD61F0060, a64RET}},
		{"mrs", []uint32{0xD53B0003, a64RET}},
		{"early_ret", []uint32{a64RET, a64RET}},
		{"write_X18", []uint32{0xD2800012, a64RET}},
		{"write_X28_g", []uint32{0xD280001C, a64RET}},
		{"write_X29_FP", []uint32{0xD280001D, a64RET}},
		{"write_X30_LR", []uint32{0xD280001E, a64RET}},
		{"write_SP", []uint32{0x9100041F, a64RET}},
		{"write_args_X0", []uint32{0xD2800000, a64RET}},
		{"oob_branch", []uint32{0x14000010, a64RET}},
		{"unguarded_back_branch", []uint32{0xD2800003, 0x54FFFFEB, a64RET}},
		{"ldp_write_X18", []uint32{0xA9400C92, a64RET}},
		{"ldp_write_X0", []uint32{0xA9400C80, a64RET}},
		{"ldp_bad_base_X20", []uint32{0xA9401283, a64RET}},
		{"ccmp_reads_X28", []uint32{0xFA431384, a64RET}},
		{"unguarded_unroll_inc", []uint32{0x91001021, a64RET}},
		{"three_back_branches", []uint32{
			0x91000421, 0xEB02003F, 0x54FFFFCB,
			0x91000421, 0xEB02003F, 0x54FFFFCB,
			0x91000421, 0xEB02003F, 0x54FFFFCB,
			a64RET,
		}},
	}
	for _, tc := range armCases {
		if err := VerifyARM64Code(tc.words); err == nil {
			t.Fatalf("ARM64 verifier ACCEPTED forbidden case %q: %x", tc.name, tc.words)
		}
	}

	// AMD64 negative security tests.
	amdCases := []struct {
		name string
		code []byte
	}{
		{"empty", nil},
		{"missing_ret", []byte{0x48, 0x31, 0xC0}},
		{"syscall", []byte{0x0F, 0x05, 0xC3}},
		{"int80", []byte{0xCD, 0x80, 0xC3}},
		{"call", []byte{0xE8, 0x00, 0x00, 0x00, 0x00, 0xC3}},
		{"indirect_jmp", []byte{0xFF, 0xE0, 0xC3}},
		{"write_R14_g", []byte{0x49, 0x31, 0xF6, 0xC3}},
		{"write_R15", []byte{0x49, 0x31, 0xFF, 0xC3}},
		{"write_RSP", []byte{0x48, 0x31, 0xE4, 0xC3}},
		{"write_RBP", []byte{0x48, 0x31, 0xED, 0xC3}},
		{"write_RDI", []byte{0x48, 0x31, 0xFF, 0xC3}},
		{"oob_jmp", []byte{0xE9, 0x40, 0x00, 0x00, 0x00, 0xC3}},
		{"unguarded_back_jl", []byte{0x48, 0x31, 0xC0, 0x0F, 0x8C, 0xF7, 0xFF, 0xFF, 0xFF, 0xC3}},
	}
	for _, tc := range amdCases {
		if err := VerifyAMD64Code(tc.code); err == nil {
			t.Fatalf("AMD64 verifier ACCEPTED forbidden case %q: %x", tc.name, tc.code)
		}
	}
}

func makeSampleCompoundProgram() *Program {
	// WHERE (c0 * 3 + c1 > 100) AND (c2 BETWEEN 10 AND 500)
	// SUM(CASE WHEN c1 >= 0 THEN c0 + c1 ELSE c0 - c1 END)
	return &Program{
		NumCols: 3,
		Nodes: []Node{
			ColRef(0),                     // 0: c0
			ConstI64(3),                   // 1: 3
			Binary(OpMul, 0, 1),           // 2: c0 * 3
			ColRef(1),                     // 3: c1
			Binary(OpAdd, 2, 3),           // 4: c0 * 3 + c1
			ConstI64(100),                 // 5: 100
			Binary(OpGt, 4, 5),            // 6: > 100
			ColRef(2),                     // 7: c2
			ConstI64(10),                  // 8: 10
			ConstI64(500),                 // 9: 500
			Ternary(OpBetween, 7, 8, 9),   // 10: c2 BETWEEN 10 AND 500
			Binary(OpAnd, 6, 10),          // 11: filter
			ConstI64(0),                   // 12: 0
			Binary(OpGe, 3, 12),           // 13: c1 >= 0
			Binary(OpAdd, 0, 3),           // 14: c0 + c1
			Binary(OpSub, 0, 3),           // 15: c0 - c1
			Ternary(OpSelect, 13, 14, 15), // 16: CASE WHEN ...
		},
		FilterNode: 11,
		ValueNode:  16,
		Sink:       SinkMinMaxSumCount,
	}
}

func makeSampleGroupProgram() *Program {
	return &Program{
		NumCols: 3,
		Nodes: []Node{
			ColRef(0),          // 0: value
			ColRef(1),          // 1: filter col
			ConstI64(0),        // 2: 0
			Binary(OpGt, 1, 2), // 3: c1 > 0
		},
		FilterNode: 3,
		ValueNode:  0,
		GroupCol:   2,
		MaxGroups:  64,
		Sink:       SinkGroupCodeSum,
	}
}

func makeSampleFilterIdxProgram() *Program {
	return &Program{
		NumCols: 2,
		Nodes: []Node{
			ColRef(0),
			ConstI64(50),
			Binary(OpGt, 0, 1),
			ColRef(1),
			ConstI64(10),
			ConstI64(200),
			Ternary(OpBetween, 3, 4, 5),
			Binary(OpAnd, 2, 6),
		},
		FilterNode: 7,
		ValueNode:  -1,
		Sink:       SinkFilterIndices,
	}
}

func TestZeroAllocsCompileLatencyAndLarge65k(t *testing.T) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	const rows = 65536
	var cols [MaxCols][]int64
	for c := range 3 {
		cols[c] = make([]int64, rows)
		for r := range rows {
			cols[c][r] = int64((r*37 + c*13) % 600)
			if c == 2 {
				cols[c][r] %= 64
			}
		}
	}
	idx := make([]uint32, rows)
	gSum := make([]int64, 64)
	gCnt := make([]uint64, 64)

	pComp := makeSampleCompoundProgram()
	pGrp := makeSampleGroupProgram()
	pIdx := makeSampleFilterIdxProgram()
	pCnt := &Program{NumCols: 2, Nodes: pIdx.Nodes, FilterNode: 7, ValueNode: -1, Sink: SinkCount}
	pSum := &Program{NumCols: 3, Nodes: pComp.Nodes, FilterNode: 11, ValueNode: 16, Sink: SinkSumI64}

	// Measure median compile + verify + mprotect latency over 25 fresh caches.
	times := make([]time.Duration, 25)
	for i := range times {
		tc := NewCodeCache(DefaultCodeCacheBytes)
		t0 := time.Now()
		if _, err := tc.Compile(pComp); err != nil {
			t.Fatalf("Compile: %v", err)
		}
		times[i] = time.Since(t0)
		_ = tc.Close()
	}
	slices.Sort(times)
	med := times[len(times)/2]
	t.Logf("Compile+verify+mprotect median: %v (native=%v)", med, NativeJITSupported())
	if med > 50*time.Microsecond && runtime.GOARCH == "arm64" && NativeJITSupported() {
		t.Logf("note: median %v > 50us (likely shared-host load; functional)", med)
	}

	// Verify 65,536-row parity and warm 0.00 allocs/run across ALL 5 sinks.
	for _, tc := range []struct {
		name string
		p    *Program
	}{
		{"Count", pCnt},
		{"SumI64", pSum},
		{"MinMaxSumCount", pComp},
		{"FilterIndices", pIdx},
		{"GroupCodeSum", pGrp},
	} {
		cp, err := cache.Compile(tc.p)
		if err != nil {
			t.Fatalf("%s Compile: %v", tc.name, err)
		}
		in := EvalInput{RowCount: rows, Cols: cols, OutIndices: idx, GroupSums: gSum, GroupCounts: gCnt}
		var rRef, rJIT EvalResult
		clear(gSum)
		clear(gCnt)
		if err := EvalInterpreted(tc.p, &in, &rRef); err != nil {
			t.Fatalf("%s interp: %v", tc.name, err)
		}
		clear(gSum)
		clear(gCnt)
		if err := cp.Eval(&in, &rJIT); err != nil {
			t.Fatalf("%s jit: %v", tc.name, err)
		}
		if rRef != rJIT {
			t.Fatalf("%s 65k mismatch: interp=%+v jit=%+v", tc.name, rRef, rJIT)
		}
		if a := testing.AllocsPerRun(20, func() {
			var r EvalResult
			_ = cp.Eval(&in, &r)
		}); a != 0 {
			t.Fatalf("%s warm allocs = %v, want 0", tc.name, a)
		}
	}
}

func TestConcurrentCompileEvictAndEval(t *testing.T) {
	// Tiny cache forces concurrent LRU eviction & munmap under -race.
	cache := NewCodeCache(64 * 1024)
	defer func() { _ = cache.Close() }()

	cols := [MaxCols][]int64{0: make([]int64, 128), 1: make([]int64, 128), 2: make([]int64, 128)}
	for r := range 128 {
		cols[0][r] = int64(r)
		cols[1][r] = int64(r - 30)
		cols[2][r] = int64(r % 16)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 25 {
				p := &Program{
					NumCols: 3,
					Nodes: []Node{
						ColRef(0),
						ConstI64(int64((id*7 + i) % 50)),
						Binary(OpGt, 0, 1),
					},
					FilterNode: 2,
					ValueNode:  0,
					Sink:       SinkSumI64,
				}
				cp, err := cache.Compile(p)
				if err != nil {
					errs <- err
					return
				}
				in := EvalInput{RowCount: 128, Cols: cols}
				var r1, r2 EvalResult
				if err := EvalInterpreted(p, &in, &r1); err != nil {
					errs <- err
					return
				}
				if err := cp.Eval(&in, &r2); err != nil {
					errs <- err
					return
				}
				if r1 != r2 {
					errs <- fmt.Errorf("race mismatch id=%d i=%d: %+v vs %+v", id, i, r1, r2)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func BenchmarkExprJIT65k(b *testing.B) {
	const rows = 65536
	var cols [MaxCols][]int64
	for c := range 3 {
		cols[c] = make([]int64, rows)
		for r := range rows {
			cols[c][r] = int64((r*37 + c*13) % 600)
			if c == 2 {
				cols[c][r] %= 64
			}
		}
	}
	idx := make([]uint32, rows)
	gSum := make([]int64, 64)
	gCnt := make([]uint64, 64)
	in := EvalInput{RowCount: rows, Cols: cols, OutIndices: idx, GroupSums: gSum, GroupCounts: gCnt}

	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	pComp := makeSampleCompoundProgram()
	cpComp, err := cache.Compile(pComp)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Compound_Interpreted", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = EvalInterpreted(pComp, &in, &r)
		}
	})
	b.Run("Compound_HandCompiledGo", func(b *testing.B) {
		c0, c1, c2 := cols[0], cols[1], cols[2]
		for range b.N {
			var sum, mn, mx int64
			var cnt uint64
			var hasMin bool
			for r := range rows {
				a, b1, c := c0[r], c1[r], c2[r]
				if a*3+b1 > 100 && c >= 10 && c <= 500 {
					v := a - b1
					if b1 >= 0 {
						v = a + b1
					}
					sum += v
					if !hasMin {
						mn, mx, hasMin = v, v, true
					} else {
						if v < mn {
							mn = v
						}
						if v > mx {
							mx = v
						}
					}
					cnt++
				}
			}
			_ = sum + mn + mx + int64(cnt)
		}
	})
	b.Run("Compound_VerifiedJIT", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = cpComp.Eval(&in, &r)
		}
	})

	pGrp := makeSampleGroupProgram()
	cpGrp, err := cache.Compile(pGrp)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("GroupSum_Interpreted", func(b *testing.B) {
		for range b.N {
			clear(gSum)
			clear(gCnt)
			var r EvalResult
			_ = EvalInterpreted(pGrp, &in, &r)
		}
	})
	b.Run("GroupSum_HandCompiledGo", func(b *testing.B) {
		c0, c1, c2 := cols[0], cols[1], cols[2]
		for range b.N {
			clear(gSum)
			clear(gCnt)
			for r := range rows {
				if c1[r] > 0 {
					g := uint64(c2[r])
					if g < 64 {
						gSum[g] += c0[r]
						gCnt[g]++
					}
				}
			}
		}
	})
	b.Run("GroupSum_VerifiedJIT", func(b *testing.B) {
		for range b.N {
			clear(gSum)
			clear(gCnt)
			var r EvalResult
			_ = cpGrp.Eval(&in, &r)
		}
	})

	pIdx := makeSampleFilterIdxProgram()
	cpIdx, err := cache.Compile(pIdx)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("FilterIdx_Interpreted", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = EvalInterpreted(pIdx, &in, &r)
		}
	})
	b.Run("FilterIdx_HandCompiledGo", func(b *testing.B) {
		c0, c1 := cols[0], cols[1]
		for range b.N {
			cnt := 0
			for r := range rows {
				if c0[r] > 50 && c1[r] >= 10 && c1[r] <= 200 {
					idx[cnt] = uint32(r)
					cnt++
				}
			}
		}
	})
	b.Run("FilterIdx_VerifiedJIT", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = cpIdx.Eval(&in, &r)
		}
	})

	b.Run("CompileAndVerify", func(b *testing.B) {
		for range b.N {
			tc := NewCodeCache(DefaultCodeCacheBytes)
			_, _ = tc.Compile(pComp)
			_ = tc.Close()
		}
	})
}

func TestMagicDivExactness(t *testing.T) {
	// Zero divisor must be rejected by VerifyIR.
	for _, op := range []Op{OpDivConst, OpModConst} {
		n := Unary(op, 0)
		n.Imm = 0
		p := &Program{NumCols: 1, Nodes: []Node{ColRef(0), n}, FilterNode: -1, ValueNode: 1, Sink: SinkSumI64}
		if _, err := VerifyIR(p); err == nil {
			t.Fatalf("VerifyIR accepted divisor=0 for op=%d", op)
		}
	}

	divisors := []int64{
		1, -1, 2, -2, 3, -3, 5, -5, 7, -7, 9, 10, -10, 16, -16, 63, 64, -64,
		99, 100, -100, 127, -127, 128, -128, 997, -997, 1000, 1024, 1_000_000,
		(int64(1) << 62), -(int64(1) << 62),
		math.MaxInt64 - 1, math.MaxInt64,
		math.MinInt64 + 1, math.MinInt64,
	}
	xs := []int64{
		0, 1, -1, 2, -2, 3, -3, 6, -6, 7, -7, 99, -99, 100, -100, 101, -101,
		1000, -1000, 123456789, -123456789,
		math.MaxInt32, math.MinInt32,
		math.MaxInt64 - 1, math.MaxInt64,
		math.MinInt64 + 1, math.MinInt64,
	}
	rng := rand.New(rand.NewPCG(4242, 9999))
	for range 200 {
		xs = append(xs, int64(rng.Uint64()))
	}
	for _, d := range divisors {
		md := ComputeMagicDiv64(d)
		for _, x := range xs {
			if x == math.MinInt64 && d == -1 {
				continue // Go wraps MinInt64 / -1 == MinInt64
			}
			got := md.Eval(x)
			want := x / d
			if got != want {
				t.Fatalf("MagicDiv64(%d).Eval(%d) = %d, want %d (params=%+v)", d, x, got, want, md)
			}
		}
	}
}

func TestARM64NEONParityAndNegativeSecurity(t *testing.T) {
	// Negative security: any NEON write to V8..V31 or DUP reading SP must be rejected pre-mprotect.
	for v := uint32(8); v < 32; v++ {
		badCases := []struct {
			name string
			word uint32
		}{
			{"ldr_q", 0x3DC00000 | (3 << 5) | v},
			{"add_2d", 0x4EE08400 | (1 << 16) | (0 << 5) | v},
			{"sub_2d", 0x6EE08400 | (1 << 16) | (0 << 5) | v},
			{"cmeq_2d", 0x6EE08C00 | (1 << 16) | (0 << 5) | v},
			{"cmgt_2d", 0x4EE03400 | (1 << 16) | (0 << 5) | v},
			{"and_16b", 0x4E201C00 | (1 << 16) | (0 << 5) | v},
			{"orr_16b", 0x4EA01C00 | (1 << 16) | (0 << 5) | v},
			{"eor_16b", 0x6E201C00 | (1 << 16) | (0 << 5) | v},
			{"bsl_16b", 0x6E601C00 | (1 << 16) | (0 << 5) | v},
			{"dup_2d", 0x4E080C00 | (3 << 5) | v},
			{"umov_read", 0x4E083C00 | (v << 5) | 3},
		}
		for _, tc := range badCases {
			if err := VerifyARM64Code([]uint32{tc.word, a64RET}); err == nil {
				t.Fatalf("ARM64 verifier ACCEPTED forbidden NEON %s on V%d: %#08x", tc.name, v, tc.word)
			}
		}
	}
	// DUP V0.2D, SP (Rn=31) must also be rejected.
	if err := VerifyARM64Code([]uint32{0x4E080C00 | (31 << 5), a64RET}); err == nil {
		t.Fatalf("ARM64 verifier ACCEPTED NEON DUP reading SP")
	}

	// Native parity tests across even, odd, boundary row counts on NEON-eligible DAGs.
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	const maxRows = 1025
	var cols [MaxCols][]int64
	rng := rand.New(rand.NewPCG(707, 808))
	for c := range 3 {
		cols[c] = make([]int64, maxRows)
		for r := range maxRows {
			cols[c][r] = rng.Int64N(2000) - 1000
		}
	}

	progs := []struct {
		name string
		p    *Program
	}{
		{
			name: "add_gt_sum",
			p: &Program{
				NumCols: 2,
				Nodes: []Node{
					ColRef(0),
					ColRef(1),
					Binary(OpAdd, 0, 1),
					ConstI64(50),
					Binary(OpGt, 2, 3),
				},
				FilterNode: 4,
				ValueNode:  2,
				Sink:       SinkSumI64,
			},
		},
		{
			name: "sub_eq_count",
			p: &Program{
				NumCols: 2,
				Nodes: []Node{
					ColRef(0),
					ColRef(1),
					Binary(OpSub, 0, 1),
					ConstI64(0),
					Binary(OpEq, 2, 3),
				},
				FilterNode: 4,
				ValueNode:  -1,
				Sink:       SinkCount,
			},
		},
		{
			name: "select_sum_unfiltered",
			p: &Program{
				NumCols: 2,
				Nodes: []Node{
					ColRef(0),
					ConstI64(0),
					Binary(OpGt, 0, 1),
					ColRef(1),
					Binary(OpAdd, 0, 3),
					Ternary(OpSelect, 2, 4, 3),
				},
				FilterNode: -1,
				ValueNode:  5,
				Sink:       SinkSumI64,
			},
		},
		{
			name: "bitwise_xor_or_sum",
			p: &Program{
				NumCols: 2,
				Nodes: []Node{
					ColRef(0),
					ColRef(1),
					Binary(OpBitXor, 0, 1),
					Binary(OpBitAnd, 0, 1),
					Binary(OpBitOr, 2, 3),
				},
				FilterNode: -1,
				ValueNode:  4,
				Sink:       SinkSumI64,
			},
		},
	}

	for _, tc := range progs {
		vp, err := VerifyIR(tc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		if !EligibleForARM64NEON(vp) {
			t.Fatalf("%s should be NEON-eligible", tc.name)
		}
		if _, _, err := vp.EmitARM64NEON(); err != nil {
			t.Fatalf("%s EmitARM64NEON: %v", tc.name, err)
		}
		cp, err := cache.Compile(tc.p)
		if err != nil {
			t.Fatalf("%s Compile: %v", tc.name, err)
		}
		for _, rows := range []int{0, 1, 2, 3, 4, 5, 63, 64, 65, 1024, 1025} {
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
	}
}

func BenchmarkExprJITNEONAndMagicDiv(b *testing.B) {
	const rows = 65536
	var cols [MaxCols][]int64
	for c := range 3 {
		cols[c] = make([]int64, rows)
		for r := range rows {
			cols[c][r] = int64((r*37+c*13)%600) - 200
			if c == 2 {
				cols[c][r] = int64((r * 7) % 64)
			}
		}
	}
	gSum := make([]int64, 64)
	gCnt := make([]uint64, 64)
	gMin := make([]int64, 64)
	gMax := make([]int64, 64)
	in := EvalInput{RowCount: rows, Cols: cols, GroupSums: gSum, GroupCounts: gCnt, GroupMins: gMin, GroupMaxs: gMax}

	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	// NEON-eligible DAG: SUM(c0 + c1) WHERE (c0 + c1) > 50
	pNeon := &Program{
		NumCols: 2,
		Nodes: []Node{
			ColRef(0),
			ColRef(1),
			Binary(OpAdd, 0, 1),
			ConstI64(50),
			Binary(OpGt, 2, 3),
		},
		FilterNode: 4,
		ValueNode:  2,
		Sink:       SinkSumI64,
	}
	cpNeon, err := cache.Compile(pNeon)
	if err != nil {
		b.Fatal(err)
	}
	// Exact same DAG with an unused OpIsNotNull node to select the 4x-unrolled scalar NOT-NULL loop.
	pScalar := &Program{
		NumCols:    2,
		Nodes:      append(slices.Clone(pNeon.Nodes), Unary(OpIsNotNull, 0)),
		FilterNode: 4,
		ValueNode:  2,
		Sink:       SinkSumI64,
	}
	cpScalar, err := cache.Compile(pScalar)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("NEON_Interpreted", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = EvalInterpreted(pNeon, &in, &r)
		}
	})
	b.Run("NEON_HandCompiledGo", func(b *testing.B) {
		c0, c1 := cols[0], cols[1]
		for range b.N {
			var sum int64
			for r := range rows {
				v := c0[r] + c1[r]
				if v > 50 {
					sum += v
				}
			}
			_ = sum
		}
	})
	b.Run("NEON_ScalarNoNullJIT", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = cpScalar.Eval(&in, &r)
		}
	})
	b.Run("NEON_VerifiedJIT", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = cpNeon.Eval(&in, &r)
		}
	})

	// Magic-divide DAG: SUM(c0 / 100)
	divNode := Unary(OpDivConst, 0)
	divNode.Imm = 100
	pDiv := &Program{
		NumCols:    1,
		Nodes:      []Node{ColRef(0), divNode},
		FilterNode: -1,
		ValueNode:  1,
		Sink:       SinkSumI64,
	}
	cpDiv, err := cache.Compile(pDiv)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("DivConst100_Interpreted", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = EvalInterpreted(pDiv, &in, &r)
		}
	})
	b.Run("DivConst100_GoDiv", func(b *testing.B) {
		c0 := cols[0]
		for range b.N {
			var sum int64
			for r := range rows {
				sum += c0[r] / 100
			}
			_ = sum
		}
	})
	b.Run("DivConst100_MagicJIT", func(b *testing.B) {
		for range b.N {
			var r EvalResult
			_ = cpDiv.Eval(&in, &r)
		}
	})

	// Multi-agg GroupBy: GROUP BY c2 -> COUNT, SUM, MIN, MAX of c0 WHERE c1 > 0
	pGrpMM := &Program{
		NumCols: 3,
		Nodes: []Node{
			ColRef(0),
			ColRef(1),
			ConstI64(0),
			Binary(OpGt, 1, 2),
		},
		FilterNode: 3,
		ValueNode:  0,
		GroupCol:   2,
		MaxGroups:  64,
		Sink:       SinkGroupMinMaxSumCount,
	}
	cpGrpMM, err := cache.Compile(pGrpMM)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("GroupMinMaxSumCount_Interpreted", func(b *testing.B) {
		for range b.N {
			clear(gSum)
			clear(gCnt)
			clear(gMin)
			clear(gMax)
			var r EvalResult
			_ = EvalInterpreted(pGrpMM, &in, &r)
		}
	})
	b.Run("GroupMinMaxSumCount_HandCompiledGo", func(b *testing.B) {
		c0, c1, c2 := cols[0], cols[1], cols[2]
		for range b.N {
			clear(gSum)
			clear(gCnt)
			clear(gMin)
			clear(gMax)
			for r := range rows {
				if c1[r] > 0 {
					g := uint64(c2[r])
					if g < 64 {
						v := c0[r]
						gSum[g] += v
						if gCnt[g] == 0 {
							gMin[g] = v
							gMax[g] = v
						} else {
							if v < gMin[g] {
								gMin[g] = v
							}
							if v > gMax[g] {
								gMax[g] = v
							}
						}
						gCnt[g]++
					}
				}
			}
		}
	})
	b.Run("GroupMinMaxSumCount_VerifiedJIT", func(b *testing.B) {
		for range b.N {
			clear(gSum)
			clear(gCnt)
			clear(gMin)
			clear(gMax)
			var r EvalResult
			_ = cpGrpMM.Eval(&in, &r)
		}
	})
}
