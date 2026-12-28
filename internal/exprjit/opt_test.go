package exprjit

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func (p *Program) computeColRanges(in *EvalInput) []ColRange {
	ranges := make([]ColRange, p.NumCols)
	for c := range p.NumCols {
		if in.RowCount == 0 {
			ranges[c] = ColRange{Min: math.MinInt64, Max: math.MaxInt64, HasNulls: true}
			continue
		}
		mn, mx := int64(math.MaxInt64), int64(math.MinInt64)
		hasNull := false
		hasVal := false
		for r := range in.RowCount {
			if len(in.ColNulls[c]) > 0 && (in.ColNulls[c][r>>6]&(uint64(1)<<(uint(r)&63))) != 0 {
				hasNull = true
				continue
			}
			v := in.Cols[c][r]
			if !hasVal {
				mn, mx, hasVal = v, v, true
			} else {
				if v < mn {
					mn = v
				}
				if v > mx {
					mx = v
				}
			}
		}
		if !hasVal {
			// All-null column: keep wide non-empty interval with HasNulls=true.
			ranges[c] = ColRange{Min: math.MinInt64, Max: math.MaxInt64, HasNulls: true}
		} else {
			ranges[c] = ColRange{Min: mn, Max: mx, HasNulls: hasNull}
		}
	}
	return ranges
}

func genProgramWithInSet(rng *rand.Rand) *Program {
	if rng.IntN(4) == 0 {
		// Build a realistic SQL IN / OR-chain predicate so optimizer collapses it to OpInBitset64.
		numCols := 1 + rng.IntN(3)
		target := int32(0)
		nodes := []Node{ColRef(0)}
		vals := []int64{-10, -5, -1, 0, 1, 2, 3, 7, 15, 22, 31, 42, 48, 50}
		k := 2 + rng.IntN(5)
		base := vals[rng.IntN(len(vals))]
		prev := int32(-1)
		for range k {
			cv := base + int64(rng.IntN(45))
			ci := int32(len(nodes))
			nodes = append(nodes, ConstI64(cv))
			eqi := int32(len(nodes))
			nodes = append(nodes, Binary(OpEq, target, ci))
			if prev < 0 {
				prev = eqi
			} else {
				ori := int32(len(nodes))
				nodes = append(nodes, Binary(OpOr, prev, eqi))
				prev = ori
			}
		}
		if rng.IntN(3) == 0 {
			nodes = append(nodes, Unary(OpNot, prev))
			prev = int32(len(nodes) - 1)
		}
		sink := SinkCount
		valNode := -1
		if rng.IntN(2) == 0 {
			sink = SinkSumI64
			valNode = int(target)
		}
		return &Program{Nodes: nodes, NumCols: numCols, FilterNode: int(prev), ValueNode: valNode, GroupCol: -1, Sink: sink}
	}
	p := genRandomProgram(rng)
	// Occasionally inject an explicit OpInBitset64 node directly.
	if rng.IntN(3) == 0 && len(p.Nodes) < MaxOps-2 {
		base := int64(rng.IntN(100) - 50)
		if rng.IntN(8) == 0 {
			base = math.MaxInt64 - 2 // exercise modular wraparound edge
		}
		mask := rng.Uint64()
		inIdx := int32(len(p.Nodes))
		p.Nodes = append(p.Nodes, InBitset64(0, base, mask))
		if p.FilterNode >= 0 && rng.IntN(2) == 0 {
			op := OpAnd
			if rng.IntN(2) == 0 {
				op = OpOr
			}
			andIdx := int32(len(p.Nodes))
			p.Nodes = append(p.Nodes, Binary(op, int32(p.FilterNode), inIdx))
			p.FilterNode = int(andIdx)
		} else {
			p.FilterNode = int(inIdx)
		}
	}
	return p
}

// TestOptAndPartialEvalDifferential50K proves Optimize + PartialEval + OpInBitset64
// across 50,000+ randomized evaluations matching unoptimized EvalInterpreted across
// live ARM64 native execution, ARM64 emu, AMD64 emu, and RV64IM emu.
func TestOptAndPartialEvalDifferential50K(t *testing.T) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	rng := rand.New(rand.NewPCG(20261223, 50505))
	const maxRows = 69
	var cols [MaxCols][]int64
	var nulls [MaxCols][]uint64
	edgeVals := []int64{0, 1, -1, 2, -2, 7, 15, 31, 42, 63, 64, math.MinInt64, math.MaxInt64}
	needWords := (maxRows + 63) >> 6
	for c := range MaxCols {
		cols[c] = make([]int64, maxRows)
		nulls[c] = make([]uint64, needWords)
		for r := range maxRows {
			if rng.IntN(4) == 0 {
				cols[c][r] = edgeVals[rng.IntN(len(edgeVals))]
			} else {
				cols[c][r] = rng.Int64N(120) - 40
			}
			if rng.IntN(5) == 0 {
				nulls[c][r>>6] |= uint64(1) << (uint(r) & 63)
			}
		}
	}

	idxA, idxB := make([]uint32, maxRows), make([]uint32, maxRows)
	gSumA, gCntA := make([]int64, 64), make([]uint64, 64)
	gSumB, gCntB := make([]int64, 64), make([]uint64, 64)
	gMinA, gMaxA := make([]int64, 64), make([]int64, 64)
	gMinB, gMaxB := make([]int64, 64), make([]int64, 64)

	rowSched := []int{0, 1, 2, 3, 4, 7, 17, 63, 64, 65, 69}
	totalChecks := 0
	skips := 0
	allMatches := 0
	inSetCollapsed := 0

	for iter := range 10000 {
		p := genProgramWithInSet(rng)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("iter %d VerifyIR: %v", iter, err)
		}
		optP, err := Optimize(p)
		if err != nil {
			t.Fatalf("iter %d Optimize: %v", iter, err)
		}
		optVP, err := VerifyIR(optP)
		if err != nil {
			t.Fatalf("iter %d VerifyIR(opt): %v (opt=%+v)", iter, err, optP)
		}
		for _, n := range optP.Nodes {
			if n.Op == OpInBitset64 {
				inSetCollapsed++
				break
			}
		}

		rows := rowSched[iter%len(rowSched)]
		withNulls := iter%2 == 1
		makeIn := func(idx []uint32, gs []int64, gc []uint64, gmn, gmx []int64) EvalInput {
			in := EvalInput{RowCount: rows, RowBase: iter & 31, Cols: cols, OutIndices: idx, GroupSums: gs, GroupCounts: gc, GroupMins: gmn, GroupMaxs: gmx}
			if withNulls {
				for c := range p.NumCols {
					if (iter+c)%3 == 0 {
						in.ColNulls[c] = nulls[c]
					}
				}
			}
			if p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount {
				clear(gs[:p.MaxGroups])
				clear(gc[:p.MaxGroups])
				clear(gmn[:p.MaxGroups])
				clear(gmx[:p.MaxGroups])
			}
			return in
		}

		inWant := makeIn(idxA, gSumA, gCntA, gMinA, gMaxA)
		var want EvalResult
		if err := EvalInterpreted(p, &inWant, &want); err != nil {
			t.Fatalf("iter %d interp(orig): %v", iter, err)
		}

		// Check 1: Optimize(p) via interpreter.
		inGot := makeIn(idxB, gSumB, gCntB, gMinB, gMaxB)
		var got EvalResult
		if err := EvalInterpreted(optP, &inGot, &got); err != nil {
			t.Fatalf("iter %d interp(opt): %v", iter, err)
		}
		if got != want {
			t.Fatalf("iter %d opt interp mismatch (nulls=%v rows=%d):\n  orig=%+v\n  opt=%+v\n  want=%+v got=%+v", iter, withNulls, rows, p, optP, want, got)
		}
		totalChecks++

		// Check 2: PartialEval(vp, realRanges).
		ranges := p.computeColRanges(&inWant)
		peP, status := vp.PartialEval(ranges)
		if _, err := VerifyIR(peP); err != nil {
			t.Fatalf("iter %d VerifyIR(pe): %v (pe=%+v)", iter, err, peP)
		}
		switch status {
		case BlockSkip:
			skips++
			if rows > 0 && want.Count != 0 {
				t.Fatalf("iter %d UNSOUND BlockSkip! want.Count=%d rows=%d\n  p=%+v\n  ranges=%+v\n  pe=%+v", iter, want.Count, rows, p, ranges, peP)
			}
		case BlockAllMatch:
			allMatches++
			if peP.FilterNode != -1 {
				t.Fatalf("iter %d BlockAllMatch left FilterNode=%d", iter, peP.FilterNode)
			}
			inPE := makeIn(idxB, gSumB, gCntB, gMinB, gMaxB)
			var gotPE EvalResult
			if err := EvalInterpreted(peP, &inPE, &gotPE); err != nil {
				t.Fatalf("iter %d interp(pe allmatch): %v", iter, err)
			}
			if gotPE != want {
				t.Fatalf("iter %d BlockAllMatch mismatch got=%+v want=%+v", iter, gotPE, want)
			}
		default:
			inPE := makeIn(idxB, gSumB, gCntB, gMinB, gMaxB)
			var gotPE EvalResult
			if err := EvalInterpreted(peP, &inPE, &gotPE); err != nil {
				t.Fatalf("iter %d interp(pe partial): %v", iter, err)
			}
			if gotPE != want {
				t.Fatalf("iter %d BlockPartial mismatch got=%+v want=%+v", iter, gotPE, want)
			}
		}
		totalChecks++

		// Check 3: Live native execution (ARM64) via Compile (which runs Optimize + selfcheck vs unoptimized oracle!).
		if iter%5 == 0 {
			cp, err := cache.Compile(p)
			if err != nil {
				t.Fatalf("iter %d Compile: %v", iter, err)
			}
			inNat := makeIn(idxB, gSumB, gCntB, gMinB, gMaxB)
			var gotNat EvalResult
			if err := cp.Eval(&inNat, &gotNat); err != nil {
				cp.Release()
				t.Fatalf("iter %d cp.Eval: %v", iter, err)
			}
			cp.Release()
			if gotNat != want {
				t.Fatalf("iter %d native mismatch got=%+v want=%+v", iter, gotNat, want)
			}
			totalChecks++
		}

		// Check 4: ARM64 emu (optVP).
		var wA []uint32
		if withNulls {
			wA, _, err = optVP.EmitARM64()
		} else {
			wA, _, err = optVP.EmitARM64NoNull()
		}
		if err != nil {
			t.Fatalf("iter %d opt.EmitARM64(): %v", iter, err)
		}
		inA := makeIn(idxB, gSumB, gCntB, gMinB, gMaxB)
		var gotA EvalResult
		mA := newEmuMem(optP, &inA, &gotA)
		if err := runARM64Emu(wA, mA); err != nil {
			t.Fatalf("iter %d arm64 emu trap: %v", iter, err)
		}
		mA.syncResult(&gotA)
		if gotA != want {
			t.Fatalf("iter %d arm64 emu mismatch got=%+v want=%+v", iter, gotA, want)
		}
		totalChecks++

		// Check 5: AMD64 emu (optVP).
		var cX []byte
		if withNulls {
			cX, err = optVP.EmitAMD64()
		} else {
			cX, err = optVP.EmitAMD64NoNull()
		}
		if err != nil {
			t.Fatalf("iter %d opt.EmitAMD64(): %v", iter, err)
		}
		inX := makeIn(idxB, gSumB, gCntB, gMinB, gMaxB)
		var gotX EvalResult
		mX := newEmuMem(optP, &inX, &gotX)
		if err := runAMD64Emu(cX, mX); err != nil {
			t.Fatalf("iter %d amd64 emu trap: %v", iter, err)
		}
		mX.syncResult(&gotX)
		if gotX != want {
			t.Fatalf("iter %d amd64 emu mismatch got=%+v want=%+v", iter, gotX, want)
		}
		totalChecks++

		// Check 6: RV64IM emu (optVP).
		var wR []uint32
		if withNulls {
			wR, _, err = optVP.EmitRISCV64()
		} else {
			wR, _, err = optVP.EmitRISCV64NoNull()
			if errors.Is(err, ErrUnsupported) {
				continue
			}
		}
		if err != nil {
			t.Fatalf("iter %d opt.EmitRISCV64(): %v", iter, err)
		}
		inR := makeIn(idxB, gSumB, gCntB, gMinB, gMaxB)
		var gotR EvalResult
		mR := newEmuMem(optP, &inR, &gotR)
		if err := runRISCV64Emu(wR, mR); err != nil {
			t.Fatalf("iter %d rv64 emu trap: %v", iter, err)
		}
		mR.syncResult(&gotR)
		if gotR != want {
			t.Fatalf("iter %d rv64 emu mismatch got=%+v want=%+v", iter, gotR, want)
		}
		if p.Sink == SinkFilterIndices && !slices.Equal(inWant.OutIndices[:want.Count], inR.OutIndices[:gotR.Count]) {
			t.Fatalf("iter %d rv64 OutIndices mismatch", iter)
		}
		totalChecks++
	}

	if totalChecks < 50_000 {
		t.Fatalf("expected >= 50,000 differential checks, got %d", totalChecks)
	}
	t.Logf("%d opt+zonemap+inset differential checks passed 100%% (BlockSkip=%d, BlockAllMatch=%d, OpInBitset64=%d)", totalChecks, skips, allMatches, inSetCollapsed)
}

func TestOpInBitset64CornersAllBackends(t *testing.T) {
	vals := []int64{
		math.MinInt64, math.MinInt64 + 1, -100, -1, 0, 1, 2, 31, 62, 63, 64, 65,
		math.MaxInt64 - 64, math.MaxInt64 - 63, math.MaxInt64 - 1, math.MaxInt64,
	}
	var cols [MaxCols][]int64
	cols[0] = vals
	nulls := [MaxCols][]uint64{}
	nulls[0] = []uint64{(1 << 0) | (1 << 5) | (1 << 10)}

	cases := []struct {
		name string
		base int64
		mask uint64
	}{
		{"empty", 0, 0},
		{"all64_zero", 0, ^uint64(0)},
		{"edges_zero", 0, (1 << 0) | (1 << 63)},
		{"neg_base", -5, (1 << 4) | (1 << 5) | (1 << 6)},
		{"max_minus_63", math.MaxInt64 - 63, (1 << 0) | (1 << 63)},
		{"wrap_max", math.MaxInt64, (1 << 0) | (1 << 1) | (1 << 2)},
	}
	for _, tc := range cases {
		p := &Program{
			NumCols:    1,
			Nodes:      []Node{ColRef(0), InBitset64(0, tc.base, tc.mask)},
			FilterNode: 1,
			ValueNode:  0,
			GroupCol:   -1,
			Sink:       SinkSumI64,
		}
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		for _, withNull := range []bool{false, true} {
			inWant := EvalInput{RowCount: len(vals), Cols: cols}
			if withNull {
				inWant.ColNulls = nulls
			}
			var want EvalResult
			if err := EvalInterpreted(p, &inWant, &want); err != nil {
				t.Fatal(err)
			}
			if !withNull {
				inFB := EvalInput{RowCount: len(vals), Cols: cols}
				var gotFB EvalResult
				if !p.evalFallbackFastNoNull(&inFB, &gotFB) || gotFB != want {
					t.Fatalf("%s fallback mismatch got=%+v want=%+v", tc.name, gotFB, want)
				}
			}
			// ARM64 emu
			var wA []uint32
			if withNull {
				wA, _, err = vp.EmitARM64()
			} else {
				wA, _, err = vp.EmitARM64NoNull()
			}
			if err != nil {
				t.Fatal(err)
			}
			var gotA EvalResult
			mA := newEmuMem(p, &inWant, &gotA)
			if err := runARM64Emu(wA, mA); err != nil {
				t.Fatal(err)
			}
			mA.syncResult(&gotA)
			if gotA != want {
				t.Fatalf("%s null=%v arm64 got=%+v want=%+v", tc.name, withNull, gotA, want)
			}
			// AMD64 emu
			var cX []byte
			if withNull {
				cX, err = vp.EmitAMD64()
			} else {
				cX, err = vp.EmitAMD64NoNull()
			}
			if err != nil {
				t.Fatal(err)
			}
			var gotX EvalResult
			mX := newEmuMem(p, &inWant, &gotX)
			if err := runAMD64Emu(cX, mX); err != nil {
				t.Fatal(err)
			}
			mX.syncResult(&gotX)
			if gotX != want {
				t.Fatalf("%s null=%v amd64 got=%+v want=%+v", tc.name, withNull, gotX, want)
			}
			// RV64IM emu
			var wR []uint32
			if withNull {
				wR, _, err = vp.EmitRISCV64()
			} else {
				wR, _, err = vp.EmitRISCV64NoNull()
			}
			if err != nil {
				t.Fatal(err)
			}
			var gotR EvalResult
			mR := newEmuMem(p, &inWant, &gotR)
			if err := runRISCV64Emu(wR, mR); err != nil {
				t.Fatal(err)
			}
			mR.syncResult(&gotR)
			if gotR != want {
				t.Fatalf("%s null=%v rv64 got=%+v want=%+v", tc.name, withNull, gotR, want)
			}
		}
	}
}

func TestOptAlgebraic3VLAndZoneMap(t *testing.T) {
	// 1. x * 0 MUST NOT fold to 0 when x is nullable!
	pMul0 := &Program{
		NumCols:    1,
		Nodes:      []Node{ColRef(0), ConstI64(0), Binary(OpMul, 0, 1)},
		FilterNode: -1,
		ValueNode:  2,
		GroupCol:   -1,
		Sink:       SinkSumI64,
	}
	optMul0, err := Optimize(pMul0)
	if err != nil {
		t.Fatal(err)
	}
	if len(optMul0.Nodes) == 1 && optMul0.Nodes[0].Op == OpConstI64 {
		t.Fatalf("UNSOUND: nullable c0 * 0 folded to constant 0!")
	}
	// With zone-map HasNulls=false, c0 * 0 MUST fold to constant 0!
	vpMul0, _ := VerifyIR(pMul0)
	peMul0, _ := vpMul0.PartialEval([]ColRange{{Min: -10, Max: 10, HasNulls: false}})
	if len(peMul0.Nodes) != 1 || peMul0.Nodes[0].Op != OpConstI64 || peMul0.Nodes[0].Imm != 0 {
		t.Fatalf("expected non-null c0 * 0 -> Const(0), got %+v", peMul0.Nodes)
	}

	// 2. OR chain of 5 OpEq collapses to 2 nodes: [ColRef, OpInBitset64] (unlocks NEON/AVX2!).
	pIn := &Program{
		NumCols: 1,
		Nodes: []Node{
			ColRef(0),
			ConstI64(10), Binary(OpEq, 0, 1),
			ConstI64(12), Binary(OpEq, 0, 3), Binary(OpOr, 2, 4),
			ConstI64(17), Binary(OpEq, 0, 6), Binary(OpOr, 5, 7),
			ConstI64(42), Binary(OpEq, 0, 9), Binary(OpOr, 8, 10),
		},
		FilterNode: 11,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       SinkCount,
	}
	optIn, err := Optimize(pIn)
	if err != nil {
		t.Fatal(err)
	}
	if len(optIn.Nodes) != 2 || optIn.Nodes[1].Op != OpInBitset64 {
		t.Fatalf("expected 12-node OR-chain -> 2-node OpInBitset64, got %+v", optIn.Nodes)
	}
	vpIn, _ := VerifyIR(optIn)
	if !EligibleForARM64NEON(vpIn) && !vpIn.EligibleForAMD64AVX2() {
		// Note: OpInBitset64 is scalar-fast (3 insns); check node shrinkage holds.
		t.Logf("collapsed 12 -> %d nodes (OpInBitset64 base=%d mask=%#x)", len(optIn.Nodes), optIn.Nodes[1].Imm, optIn.Nodes[1].Mask)
	}

	// 3. Zone-map BlockSkip (even when HasNulls=true!) and BlockAllMatch.
	_, stSkip := vpIn.PartialEval([]ColRange{{Min: 100, Max: 200, HasNulls: true}})
	if stSkip != BlockSkip {
		t.Fatalf("expected BlockSkip for [100,200], got %v", stSkip)
	}
	pRange := &Program{
		NumCols:    1,
		Nodes:      []Node{ColRef(0), ConstI64(0), Binary(OpGe, 0, 1)},
		FilterNode: 2,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       SinkCount,
	}
	vpRange, _ := VerifyIR(pRange)
	peAll, stAll := vpRange.PartialEval([]ColRange{{Min: 5, Max: 50, HasNulls: false}})
	if stAll != BlockAllMatch || peAll.FilterNode != -1 {
		t.Fatalf("expected BlockAllMatch with FilterNode=-1, got status=%v filter=%d", stAll, peAll.FilterNode)
	}

	// 4. OpAbs eliminated when Min >= 0.
	pAbs := &Program{
		NumCols:    1,
		Nodes:      []Node{ColRef(0), Unary(OpAbs, 0)},
		FilterNode: -1,
		ValueNode:  1,
		GroupCol:   -1,
		Sink:       SinkSumI64,
	}
	vpAbs, _ := VerifyIR(pAbs)
	peAbs, _ := vpAbs.PartialEval([]ColRange{{Min: 0, Max: 100, HasNulls: false}})
	if len(peAbs.Nodes) != 1 || peAbs.Nodes[0].Op != OpColRef {
		t.Fatalf("expected OpAbs eliminated when Min>=0, got %+v", peAbs.Nodes)
	}

	// 5. Strength reduction: x * 8 -> x << 3, NOT(a < b) -> a >= b.
	pSR := &Program{
		NumCols: 1,
		Nodes: []Node{
			ColRef(0), ConstI64(8), Binary(OpMul, 0, 1),
			ConstI64(100), Binary(OpLt, 2, 3), Unary(OpNot, 4),
		},
		FilterNode: 5,
		ValueNode:  2,
		GroupCol:   -1,
		Sink:       SinkSumI64,
	}
	optSR, err := Optimize(pSR)
	if err != nil {
		t.Fatal(err)
	}
	foundShl, foundGe := false, false
	for _, n := range optSR.Nodes {
		if n.Op == OpShl {
			foundShl = true
		}
		if n.Op == OpGe {
			foundGe = true
		}
	}
	if !foundShl || !foundGe {
		t.Fatalf("expected x*8->x<<3 and NOT(<)->(>=), got %+v", optSR.Nodes)
	}
}

func TestOptAndPartialEvalZeroAllocs(t *testing.T) {
	p := &Program{
		NumCols: 1,
		Nodes: []Node{
			ColRef(0),
			ConstI64(10), Binary(OpEq, 0, 1),
			ConstI64(12), Binary(OpEq, 0, 3), Binary(OpOr, 2, 4),
			ConstI64(17), Binary(OpEq, 0, 6), Binary(OpOr, 5, 7),
			ConstI64(42), Binary(OpEq, 0, 9), Binary(OpOr, 8, 10),
		},
		FilterNode: 11,
		ValueNode:  0,
		GroupCol:   -1,
		Sink:       SinkSumI64,
	}
	vp, err := VerifyIR(p)
	if err != nil {
		t.Fatal(err)
	}
	var dst [MaxOps]Node
	ranges := []ColRange{{Min: 0, Max: 100, HasNulls: false}}

	optAllocs := testing.AllocsPerRun(200, func() {
		_, _ = p.OptimizeInto(dst[:0])
	})
	if optAllocs != 0 {
		t.Fatalf("OptimizeInto allocated %.2f/run, want 0", optAllocs)
	}
	peAllocs := testing.AllocsPerRun(200, func() {
		_, _ = PartialEvalInto(vp, ranges, dst[:0])
	})
	if peAllocs != 0 {
		t.Fatalf("PartialEvalInto allocated %.2f/run, want 0", peAllocs)
	}

	// Native OpInBitset64 Eval warm 0.00 allocs/run.
	cache := NewCodeCache(0)
	defer cache.Close()
	cp, err := cache.Compile(p)
	if err != nil {
		t.Fatal(err)
	}
	defer cp.Release()
	var cols [MaxCols][]int64
	cols[0] = make([]int64, 4096)
	for i := range cols[0] {
		cols[0][i] = int64(i % 64)
	}
	in := EvalInput{RowCount: 4096, Cols: cols}
	var res EvalResult
	evalAllocs := testing.AllocsPerRun(200, func() {
		res = EvalResult{}
		_ = cp.Eval(&in, &res)
	})
	if evalAllocs != 0 {
		t.Fatalf("native OpInBitset64 Eval allocated %.2f/run, want 0", evalAllocs)
	}
}

func BenchmarkInBitset64VsOrChain(b *testing.B) {
	const n = 16384
	var cols [MaxCols][]int64
	cols[0] = make([]int64, n)
	for i := range n {
		cols[0][i] = int64((i * 17) % 80)
	}
	in := EvalInput{RowCount: n, Cols: cols}
	pOr := &Program{
		NumCols: 1,
		Nodes: []Node{
			ColRef(0),
			ConstI64(3), Binary(OpEq, 0, 1),
			ConstI64(7), Binary(OpEq, 0, 3), Binary(OpOr, 2, 4),
			ConstI64(11), Binary(OpEq, 0, 6), Binary(OpOr, 5, 7),
			ConstI64(19), Binary(OpEq, 0, 9), Binary(OpOr, 8, 10),
			ConstI64(29), Binary(OpEq, 0, 12), Binary(OpOr, 11, 13),
			ConstI64(41), Binary(OpEq, 0, 15), Binary(OpOr, 14, 16),
			ConstI64(53), Binary(OpEq, 0, 18), Binary(OpOr, 17, 19),
			ConstI64(61), Binary(OpEq, 0, 21), Binary(OpOr, 20, 22),
		},
		FilterNode: 23,
		ValueNode:  0,
		GroupCol:   -1,
		Sink:       SinkSumI64,
	}
	optP, err := Optimize(pOr)
	if err != nil {
		b.Fatal(err)
	}
	cache := NewCodeCache(0)
	defer cache.Close()
	cpOpt, err := cache.Compile(pOr)
	if err != nil {
		b.Fatal(err)
	}
	defer cpOpt.Release()

	var res EvalResult
	b.Run("interp_or8", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = EvalInterpreted(pOr, &in, &res)
		}
	})
	b.Run("interp_inset64", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = EvalInterpreted(optP, &in, &res)
		}
	})
	b.Run("native_inset64", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = cpOpt.Eval(&in, &res)
		}
	})
}

func TestPartialEvalModuloRange(t *testing.T) {
	// Reducing x % 8 to x & 7 must keep the original mask as the upper bound.
	mod := Unary(OpModConst, 0)
	mod.Imm = 8
	p := Program{
		NumCols: 1, FilterNode: 3, ValueNode: -1, GroupCol: -1, Sink: SinkCount,
		Nodes: []Node{ColRef(0), mod, ConstI64(3), Binary(OpEq, 1, 2)},
	}
	vp, err := VerifyIR(&p)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		max  int64
		want BlockStatus
	}{{2, BlockSkip}, {15, BlockPartial}} {
		_, status := vp.PartialEval([]ColRange{{Min: 0, Max: tc.max}})
		if status != tc.want {
			t.Fatalf("x %% 8 = 3 for x in [0,%d]: got %v, want %v", tc.max, status, tc.want)
		}
	}
}

func TestPartialEvalMaxOpsFallback(t *testing.T) {
	// Lowering the modulo would need one extra constant in an already full DAG.
	var nodes, dst [MaxOps]Node
	nodes[0] = ColRef(0)
	nodes[1] = Unary(OpModConst, 0)
	nodes[1].Imm = 8
	for i := 2; i < len(nodes); i++ {
		nodes[i] = Binary(OpAdd, int32(i-1), 0)
	}
	p := Program{
		Nodes: nodes[:], NumCols: 1, Sink: SinkSumI64,
		FilterNode: -1, GroupCol: -1, ValueNode: MaxOps - 1,
	}
	vp, err := VerifyIR(&p)
	if err != nil {
		t.Fatal(err)
	}
	got, status := PartialEvalInto(vp, []ColRange{{Min: 0, Max: 15}}, dst[:0])
	if status != BlockPartial || got.ValueNode != p.ValueNode || !slices.Equal(got.Nodes, p.Nodes) || &got.Nodes[0] != &dst[0] {
		t.Fatal("expected the original program in caller storage when expansion exceeds MaxOps")
	}
}
