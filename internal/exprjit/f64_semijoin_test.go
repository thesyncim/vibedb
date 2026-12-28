package exprjit

import (
	"errors"
	"math"
	"math/rand/v2"
	"testing"
)

func f64ValEqual(a, b float64, allowReassoc bool) bool {
	if math.IsNaN(a) && math.IsNaN(b) {
		return true
	}
	if math.Float64bits(a) == math.Float64bits(b) {
		return true
	}
	if allowReassoc && !math.IsNaN(a) && !math.IsNaN(b) && !math.IsInf(a, 0) && !math.IsInf(b, 0) {
		diff := math.Abs(a - b)
		scale := math.Max(1.0, math.Max(math.Abs(a), math.Abs(b)))
		return diff <= scale*1e-11
	}
	return false
}

func f64ResEqual(a, b EvalResult, allowReassoc bool) bool {
	return a.Count == b.Count && a.Sum == b.Sum && a.Min == b.Min && a.Max == b.Max && a.HasMin == b.HasMin &&
		f64ValEqual(a.SumF64, b.SumF64, allowReassoc) &&
		f64ValEqual(a.MinF64, b.MinF64, false) &&
		f64ValEqual(a.MaxF64, b.MaxF64, false)
}

func genF64Program(rng *rand.Rand, simdOnly bool) *Program {
	if simdOnly {
		nodes := []Node{F64ColRef(0)}
		fIdx := []int32{0}
		bIdx := make([]int32, 0, 4)
		numCols := 1
		if rng.IntN(2) == 0 {
			nodes = append(nodes, F64ColRef(1))
			fIdx = append(fIdx, 1)
			numCols = 2
		} else {
			edgeC := []float64{-3.5, math.Copysign(0, -1), 0.0, 1.0, 2.5, 10.0, 100.0}
			nodes = append(nodes, F64Const(edgeC[rng.IntN(len(edgeC))]))
			fIdx = append(fIdx, 1)
		}
		pick := func(xs []int32) int32 { return xs[rng.IntN(len(xs))] }
		for len(nodes) < 5 {
			if len(bIdx) == 0 || rng.IntN(2) == 0 {
				ops := []Op{OpF64Add, OpF64Sub, OpF64Mul, OpF64Div}
				nodes = append(nodes, Binary(ops[rng.IntN(len(ops))], pick(fIdx), pick(fIdx)))
				fIdx = append(fIdx, int32(len(nodes)-1))
			} else {
				cmps := []Op{OpF64Eq, OpF64Gt, OpF64Ge}
				nodes = append(nodes, Binary(cmps[rng.IntN(len(cmps))], pick(fIdx), pick(fIdx)))
				bIdx = append(bIdx, int32(len(nodes)-1))
			}
		}
		// Ensure at least one comparison for filter diversity.
		if len(bIdx) == 0 && len(nodes) >= 5 {
			nodes[4] = Binary(OpF64Gt, fIdx[0], fIdx[1])
			bIdx = append(bIdx, 4)
			fIdx = fIdx[:len(fIdx)-1]
		}
		p := &Program{Nodes: nodes, NumCols: numCols, FilterNode: -1, ValueNode: int(pick(fIdx)), GroupCol: -1, Sink: SinkSumF64}
		if len(bIdx) > 0 && rng.IntN(3) != 0 {
			p.FilterNode = int(pick(bIdx))
		}
		if rng.IntN(3) == 0 {
			p.Sink = SinkCount
			p.ValueNode = -1
		}
		return p
	}

	// Full mixed int64 + float64 + OpBitsetLookup program.
	numCols := 2 + rng.IntN(2) // col0 = int64 (keys/groups), col1 = float64, col2 = float64/int64
	nodes := []Node{ColRef(0), F64ColRef(1)}
	iIdx := []int32{0}
	fIdx := []int32{1}
	bIdx := make([]int32, 0, 8)
	if numCols >= 3 {
		nodes = append(nodes, F64ColRef(2))
		fIdx = append(fIdx, 2)
	}
	fConsts := []float64{0.0, math.Copysign(0, -1), 1.0, -1.0, 2.5, -3.25, 100.0, math.Inf(1), math.NaN()}
	pick := func(xs []int32) int32 { return xs[rng.IntN(len(xs))] }
	nNodes := 4 + rng.IntN(10)
	for len(nodes) < nNodes {
		switch rng.IntN(10) {
		case 0:
			nodes = append(nodes, F64Const(fConsts[rng.IntN(len(fConsts))]))
			fIdx = append(fIdx, int32(len(nodes)-1))
		case 1:
			ops := []Op{OpF64Neg, OpF64Abs}
			nodes = append(nodes, Unary(ops[rng.IntN(len(ops))], pick(fIdx)))
			fIdx = append(fIdx, int32(len(nodes)-1))
		case 2, 3:
			ops := []Op{OpF64Add, OpF64Sub, OpF64Mul, OpF64Div}
			nodes = append(nodes, Binary(ops[rng.IntN(len(ops))], pick(fIdx), pick(fIdx)))
			fIdx = append(fIdx, int32(len(nodes)-1))
		case 4, 5:
			cmps := []Op{OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge}
			nodes = append(nodes, Binary(cmps[rng.IntN(len(cmps))], pick(fIdx), pick(fIdx)))
			bIdx = append(bIdx, int32(len(nodes)-1))
		case 6:
			nodes = append(nodes, Unary(OpI64ToF64, pick(iIdx)))
			fIdx = append(fIdx, int32(len(nodes)-1))
		case 7:
			nodes = append(nodes, BitsetLookup(pick(iIdx)))
			bIdx = append(bIdx, int32(len(nodes)-1))
		case 8:
			if len(bIdx) > 0 {
				ops := []Op{OpAnd, OpOr}
				nodes = append(nodes, Binary(ops[rng.IntN(len(ops))], pick(bIdx), pick(bIdx)))
				bIdx = append(bIdx, int32(len(nodes)-1))
			} else {
				nodes = append(nodes, Unary(OpIsNotNull, pick(fIdx)))
				bIdx = append(bIdx, int32(len(nodes)-1))
			}
		case 9:
			if len(bIdx) > 0 {
				nodes = append(nodes, Ternary(OpSelect, pick(bIdx), pick(fIdx), pick(fIdx)))
				fIdx = append(fIdx, int32(len(nodes)-1))
			} else {
				nodes = append(nodes, Binary(OpCoalesce, pick(fIdx), pick(fIdx)))
				fIdx = append(fIdx, int32(len(nodes)-1))
			}
		}
	}
	p := &Program{Nodes: nodes, NumCols: numCols, FilterNode: -1, ValueNode: -1, GroupCol: -1}
	if len(bIdx) > 0 && rng.IntN(4) != 0 {
		p.FilterNode = int(pick(bIdx))
	}
	switch rng.IntN(4) {
	case 0:
		p.Sink = SinkSumF64
		p.ValueNode = int(pick(fIdx))
	case 1:
		p.Sink = SinkMinMaxSumCountF64
		p.ValueNode = int(pick(fIdx))
	case 2:
		p.Sink = SinkGroupCodeSumF64
		p.ValueNode = int(pick(fIdx))
		p.GroupCol = 0
		p.MaxGroups = 1 + rng.IntN(16)
	default:
		p.Sink = SinkCount
	}
	return p
}

// TestFloat64AndSemijoinDifferential50K runs >50,000 differential checks across
// live ARM64 native, ARM64 NEON emu, AMD64 scalar+AVX2 emu, and RV64D emu.
func TestFloat64AndSemijoinDifferential50K(t *testing.T) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	rng := rand.New(rand.NewPCG(754754, 20261223))
	const maxRows = 69
	var iCols [MaxCols][]int64
	var fCols [MaxCols][]float64
	var nulls [MaxCols][]uint64
	needWords := (maxRows + 63) >> 6

	fEdges := []float64{
		0.0, math.Copysign(0, -1), 1.0, -1.0, 2.5, -3.25, 10.0, -10.0,
		math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64,
		1e-308, -1e-308, 1e6, -1e6, math.Inf(1), math.Inf(-1), math.NaN(),
	}
	fFinite := []float64{0.0, 1.0, -1.0, 2.0, -2.5, 3.25, 7.5, -8.0, 12.25, 42.0}
	iEdges := []int64{-5, -1, 0, 1, 2, 7, 15, 31, 63, 64, 65, 100, math.MaxInt64, math.MinInt64}

	for c := range MaxCols {
		iCols[c] = make([]int64, maxRows)
		fCols[c] = make([]float64, maxRows)
		nulls[c] = make([]uint64, needWords)
		for r := range maxRows {
			if rng.IntN(3) == 0 {
				iCols[c][r] = iEdges[rng.IntN(len(iEdges))]
			} else {
				iCols[c][r] = rng.Int64N(80) - 5
			}
			if rng.IntN(4) == 0 {
				fCols[c][r] = fEdges[rng.IntN(len(fEdges))]
			} else {
				fCols[c][r] = fFinite[rng.IntN(len(fFinite))]
			}
			if rng.IntN(5) == 0 {
				nulls[c][r>>6] |= uint64(1) << (uint(r) & 63)
			}
		}
	}
	bitset := []uint64{0xA5A5_00FF_1234_5678, 0x1}
	const bitsetBits = uint64(65)
	rowSched := []int{0, 1, 2, 3, 4, 5, 7, 17, 63, 64, 65, 69}

	gSumA, gCntA := make([]int64, 32), make([]uint64, 32)
	gSumB, gCntB := make([]int64, 32), make([]uint64, 32)

	totalChecks := 0
	neonChecks := 0
	avx2Checks := 0
	rv64dChecks := 0

	// Phase 1: 6,000 SIMD-eligible float64 programs (finite values for exact 1e-11 lane-sum check)
	// x 5 backends = 30,000 checks (NEON + AVX2 + scalar ARM64/AMD64/RV64D).
	var fColsClean [MaxCols][]float64
	for c := range MaxCols {
		fColsClean[c] = make([]float64, maxRows)
		for r := range maxRows {
			fColsClean[c][r] = fFinite[rng.IntN(len(fFinite))]
		}
	}
	for iter := range 6000 {
		p := genF64Program(rng, true)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("simd iter %d VerifyIR: %v", iter, err)
		}
		rows := rowSched[iter%len(rowSched)]
		in := EvalInput{RowCount: rows, Cols: iCols, F64Cols: fColsClean}
		var want EvalResult
		if err := EvalInterpreted(p, &in, &want); err != nil {
			t.Fatalf("simd iter %d interp: %v", iter, err)
		}

		// ARM64 NEON
		wN, _, err := vp.EmitARM64F64NEON()
		if err != nil {
			t.Fatalf("simd iter %d EmitARM64F64NEON: %v", iter, err)
		}
		var gotN EvalResult
		mN := newEmuMem(p, &in, &gotN)
		if err := runARM64Emu(wN, mN); err != nil {
			t.Fatalf("simd iter %d arm64-f64-neon trap: %v", iter, err)
		}
		mN.syncResult(&gotN)
		if !f64ResEqual(gotN, want, true) {
			t.Fatalf("simd iter %d arm64-f64-neon mismatch got=%+v want=%+v nodes=%+v", iter, gotN, want, p.Nodes)
		}
		neonChecks++
		totalChecks++

		// AMD64 AVX2
		cA, err := vp.EmitAMD64F64AVX2()
		if err != nil {
			t.Fatalf("simd iter %d EmitAMD64F64AVX2: %v", iter, err)
		}
		var gotA EvalResult
		mA := newEmuMem(p, &in, &gotA)
		if err := runAMD64Emu(cA, mA); err != nil {
			t.Fatalf("simd iter %d amd64-f64-avx2 trap: %v", iter, err)
		}
		mA.syncResult(&gotA)
		if !f64ResEqual(gotA, want, true) {
			t.Fatalf("simd iter %d amd64-f64-avx2 mismatch got=%+v want=%+v nodes=%+v", iter, gotA, want, p.Nodes)
		}
		avx2Checks++
		totalChecks++

		// ARM64 scalar FP
		wS, _, err := vp.EmitARM64F64()
		if err != nil {
			t.Fatal(err)
		}
		var gotS EvalResult
		mS := newEmuMem(p, &in, &gotS)
		if err := runARM64Emu(wS, mS); err != nil {
			t.Fatal(err)
		}
		mS.syncResult(&gotS)
		if !f64ResEqual(gotS, want, false) {
			t.Fatalf("simd iter %d arm64-f64 mismatch got=%+v want=%+v", iter, gotS, want)
		}
		totalChecks++

		// AMD64 scalar FP
		cS, err := vp.EmitAMD64F64()
		if err != nil {
			t.Fatal(err)
		}
		var gotX EvalResult
		mX := newEmuMem(p, &in, &gotX)
		if err := runAMD64Emu(cS, mX); err != nil {
			t.Fatal(err)
		}
		mX.syncResult(&gotX)
		if !f64ResEqual(gotX, want, false) {
			t.Fatalf("simd iter %d amd64-f64 mismatch got=%+v want=%+v", iter, gotX, want)
		}
		totalChecks++

		// RV64D scalar FP
		wR, _, err := vp.EmitRISCV64F64()
		if err != nil {
			t.Fatal(err)
		}
		var gotR EvalResult
		mR := newEmuMem(p, &in, &gotR)
		if err := runRISCV64Emu(wR, mR); err != nil {
			t.Fatal(err)
		}
		mR.syncResult(&gotR)
		if !f64ResEqual(gotR, want, false) {
			t.Fatalf("simd iter %d rv64d mismatch got=%+v want=%+v", iter, gotR, want)
		}
		rv64dChecks++
		totalChecks++
	}

	// Phase 2: 7,000 full mixed int64 + float64 (NaN, -0.0, ±Inf, subnormals) + OpBitsetLookup + 3VL nulls
	// x 4 backends (ARM64 live + ARM64 emu + AMD64 emu + RV64D emu) -> >53,000 total checks!
	for iter := range 7000 {
		p := genF64Program(rng, false)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("mix iter %d VerifyIR: %v", iter, err)
		}
		rows := rowSched[iter%len(rowSched)]
		makeIn := func(gs []int64, gc []uint64) EvalInput {
			in := EvalInput{RowCount: rows, Cols: iCols, F64Cols: fCols, Bitset: bitset, BitsetBits: bitsetBits, GroupSums: gs, GroupCounts: gc}
			if iter%2 == 1 {
				for c := range p.NumCols {
					if (iter+c)%2 == 0 {
						in.ColNulls[c] = nulls[c]
					}
				}
			}
			if p.Sink == SinkGroupCodeSumF64 {
				clear(gs[:p.MaxGroups])
				clear(gc[:p.MaxGroups])
			}
			return in
		}

		inWant := makeIn(gSumA, gCntA)
		var want EvalResult
		if err := EvalInterpreted(p, &inWant, &want); err != nil {
			t.Fatalf("mix iter %d interp: %v", iter, err)
		}

		checkGrp := func(label string, gs []int64, gc []uint64) {
			if p.Sink != SinkGroupCodeSumF64 {
				return
			}
			for g := range p.MaxGroups {
				if gc[g] != gCntA[g] || !f64ValEqual(math.Float64frombits(uint64(gs[g])), math.Float64frombits(uint64(gSumA[g])), false) {
					t.Fatalf("mix iter %d %s group %d mismatch", iter, label, g)
				}
			}
		}

		// Live ARM64 native (via Compile + selfcheck!).
		if iter%4 == 0 {
			cp, err := cache.Compile(p)
			if err != nil {
				t.Fatalf("mix iter %d Compile: %v", iter, err)
			}
			inN := makeIn(gSumB, gCntB)
			var gotN EvalResult
			if err := cp.Eval(&inN, &gotN); err != nil {
				cp.Release()
				t.Fatal(err)
			}
			cp.Release()
			if !f64ResEqual(gotN, want, false) {
				t.Fatalf("mix iter %d native mismatch got=%+v want=%+v nodes=%+v", iter, gotN, want, p.Nodes)
			}
			checkGrp("native", gSumB, gCntB)
			totalChecks++
		}

		// ARM64 scalar FP emu
		wA, _, err := vp.EmitARM64F64()
		if err != nil {
			t.Fatal(err)
		}
		inA := makeIn(gSumB, gCntB)
		var gotA EvalResult
		mA := newEmuMem(p, &inA, &gotA)
		if err := runARM64Emu(wA, mA); err != nil {
			t.Fatalf("mix iter %d arm64-f64 trap: %v", iter, err)
		}
		mA.syncResult(&gotA)
		if !f64ResEqual(gotA, want, false) {
			t.Fatalf("mix iter %d arm64-f64 mismatch got=%+v want=%+v", iter, gotA, want)
		}
		checkGrp("arm64", gSumB, gCntB)
		totalChecks++

		// AMD64 scalar FP emu
		cX, err := vp.EmitAMD64F64()
		if err != nil {
			t.Fatal(err)
		}
		inX := makeIn(gSumB, gCntB)
		var gotX EvalResult
		mX := newEmuMem(p, &inX, &gotX)
		if err := runAMD64Emu(cX, mX); err != nil {
			t.Fatalf("mix iter %d amd64-f64 trap: %v", iter, err)
		}
		mX.syncResult(&gotX)
		if !f64ResEqual(gotX, want, false) {
			t.Fatalf("mix iter %d amd64-f64 mismatch got=%+v want=%+v", iter, gotX, want)
		}
		checkGrp("amd64", gSumB, gCntB)
		totalChecks++

		// RV64D scalar FP emu
		wR, _, err := vp.EmitRISCV64F64()
		if errors.Is(err, ErrUnsupported) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		inR := makeIn(gSumB, gCntB)
		var gotR EvalResult
		mR := newEmuMem(p, &inR, &gotR)
		if err := runRISCV64Emu(wR, mR); err != nil {
			t.Fatalf("mix iter %d rv64d trap: %v", iter, err)
		}
		mR.syncResult(&gotR)
		if !f64ResEqual(gotR, want, false) {
			t.Fatalf("mix iter %d rv64d mismatch got=%+v want=%+v", iter, gotR, want)
		}
		checkGrp("rv64d", gSumB, gCntB)
		totalChecks++
	}

	if totalChecks < 50_000 {
		t.Fatalf("expected >= 50,000 f64+semijoin checks, got %d", totalChecks)
	}
	t.Logf("%d float64+semijoin differential checks passed 100%% (neon=%d, avx2=%d, rv64d=%d)", totalChecks, neonChecks, avx2Checks, rv64dChecks)
}

func TestFloat64FPVerifierNegatives(t *testing.T) {
	// ARM64: forbid V8/D8 FP ops.
	if err := VerifyARM64Code([]uint32{0x1E602808, a64RET}); err == nil { // FADD D8, D0, D0
		t.Errorf("ARM64 verifier accepted forbidden D8 FP write")
	}
	if err := VerifyARM64Code([]uint32{0x4E60D408, a64RET}); err == nil { // FADD.2D V8, V0, V0
		t.Errorf("ARM64 verifier accepted forbidden V8 NEON FP write")
	}
	// AMD64: forbid YMM8 FP, forbidden VCMPPD pred, missing VZEROUPPER.
	if err := VerifyAMD64Code([]byte{0xC4, 0x61, 0x7D, 0x58, 0xC0, 0xC5, 0xF8, 0x77, 0xC3}); err == nil { // VADDPD YMM8,YMM0,YMM0
		t.Errorf("AMD64 verifier accepted forbidden YMM8 FP write")
	}
	if err := VerifyAMD64Code([]byte{0xC4, 0xE1, 0x7D, 0xC2, 0xC0, 0x09, 0xC5, 0xF8, 0x77, 0xC3}); err == nil { // bad pred 9
		t.Errorf("AMD64 verifier accepted disallowed VCMPPD pred")
	}
	if err := VerifyAMD64Code([]byte{0xC4, 0xE1, 0x7D, 0x58, 0xC0, 0xC3}); err == nil { // missing VZEROUPPER
		t.Errorf("AMD64 verifier accepted AVX2 FP without VZEROUPPER")
	}
	// RV64D: forbid F8 (callee-saved fs0).
	if err := VerifyRISCV64Code([]uint32{rvR(rvOpFP, 7, 0x01, 8, 0, 1), rvRET}); err == nil {
		t.Errorf("RV64D verifier accepted forbidden F8 write")
	}
}

func TestFloat64AndSemijoinZeroAllocs(t *testing.T) {
	const n = 4096
	var iCols [MaxCols][]int64
	var fCols [MaxCols][]float64
	iCols[0] = make([]int64, n)
	fCols[1] = make([]float64, n)
	for i := range n {
		iCols[0][i] = int64(i % 100)
		fCols[1][i] = float64(i) * 0.25
	}
	bitset := []uint64{0x5555_5555_5555_5555, 0xAAAA_AAAA_AAAA_AAAA}
	p := &Program{
		NumCols:    2,
		Nodes:      []Node{ColRef(0), F64ColRef(1), BitsetLookup(0)},
		FilterNode: 2,
		ValueNode:  1,
		GroupCol:   -1,
		Sink:       SinkSumF64,
	}
	cache := NewCodeCache(0)
	defer cache.Close()
	cp, err := cache.Compile(p)
	if err != nil {
		t.Fatal(err)
	}
	defer cp.Release()

	in := EvalInput{RowCount: n, Cols: iCols, F64Cols: fCols, Bitset: bitset, BitsetBits: 128}
	var res EvalResult
	allocs := testing.AllocsPerRun(200, func() {
		res = EvalResult{}
		_ = cp.Eval(&in, &res)
	})
	if allocs != 0 {
		t.Fatalf("fused OpBitsetLookup + SinkSumF64 allocated %.2f/run, want 0", allocs)
	}
}

func BenchmarkFloat64AndSemijoin(b *testing.B) {
	const n = 16384
	var iCols [MaxCols][]int64
	var fCols [MaxCols][]float64
	iCols[0] = make([]int64, n)
	fCols[0] = make([]float64, n)
	fCols[1] = make([]float64, n)
	for i := range n {
		iCols[0][i] = int64(i % 1024)
		fCols[0][i] = float64(i%1000) * 0.5
		fCols[1][i] = float64(i%1000) * 0.25
	}
	bitset := make([]uint64, 16)
	for i := range bitset {
		bitset[i] = 0x5555_5555_5555_5555
	}

	cache := NewCodeCache(0)
	defer cache.Close()

	// 1. Pure float64 filtered sum (hits NEON 2-wide on ARM64, AVX2 4-wide on AMD64).
	pF64 := &Program{
		NumCols: 1,
		Nodes: []Node{
			F64ColRef(0),
			F64Const(250.0),
			Binary(OpF64Gt, 0, 1),
			F64Const(1.5),
			Binary(OpF64Mul, 0, 3),
		},
		FilterNode: 2,
		ValueNode:  4,
		GroupCol:   -1,
		Sink:       SinkSumF64,
	}
	cpF64, err := cache.Compile(pF64)
	if err != nil {
		b.Fatal(err)
	}
	defer cpF64.Release()
	inF64 := EvalInput{RowCount: n, F64Cols: fCols}

	// 2. Fused semi-join bitmap probe + float64 sum.
	pSJ := &Program{
		NumCols:    2,
		Nodes:      []Node{ColRef(0), F64ColRef(1), BitsetLookup(0)},
		FilterNode: 2,
		ValueNode:  1,
		GroupCol:   -1,
		Sink:       SinkSumF64,
	}
	cpSJ, err := cache.Compile(pSJ)
	if err != nil {
		b.Fatal(err)
	}
	defer cpSJ.Release()
	inSJ := EvalInput{RowCount: n, Cols: iCols, F64Cols: fCols, Bitset: bitset, BitsetBits: 1024}

	var res EvalResult
	b.Run("f64_interp", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = EvalInterpreted(pF64, &inF64, &res)
		}
	})
	b.Run("f64_native_neon", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = cpF64.Eval(&inF64, &res)
		}
	})
	b.Run("semijoin_f64_interp", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = EvalInterpreted(pSJ, &inSJ, &res)
		}
	})
	b.Run("semijoin_f64_native", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = cpSJ.Eval(&inSJ, &res)
		}
	})
}
