package exprjit

import (
	"errors"
	"go/parser"
	"go/token"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func genSIMDEligibleProgram(rng *rand.Rand) *Program {
	numCols := 1 + rng.IntN(3)
	// Keep <= 5 nodes so BOTH ARM64 NEON (<=6) and AMD64 AVX2 (<=5) execute!
	nodes := make([]Node, 0, 5)
	for c := range numCols {
		if len(nodes) < 2 {
			nodes = append(nodes, Node{Op: OpColRef, Col: uint8(c)})
		}
	}
	if len(nodes) < 3 && rng.IntN(2) == 0 {
		vals := []int64{-5, -1, 0, 1, 3, 7, 42, math.MaxInt64}
		nodes = append(nodes, Node{Op: OpConstI64, Imm: vals[rng.IntN(len(vals))]})
	}
	// Track int64 / bool indices.
	intIdx := make([]int32, 0, 5)
	boolIdx := make([]int32, 0, 5)
	for i := range nodes {
		intIdx = append(intIdx, int32(i))
	}
	pick := func(xs []int32) int32 { return xs[rng.IntN(len(xs))] }
	for len(nodes) < 5 {
		choice := rng.IntN(6)
		switch {
		case choice <= 1:
			ops := []Op{OpAdd, OpSub, OpBitAnd, OpBitOr, OpBitXor}
			nodes = append(nodes, Node{Op: ops[rng.IntN(len(ops))], A: pick(intIdx), B: pick(intIdx)})
			intIdx = append(intIdx, int32(len(nodes)-1))
		case choice <= 3:
			op := OpEq
			if rng.IntN(2) == 0 {
				op = OpGt
			}
			nodes = append(nodes, Node{Op: op, A: pick(intIdx), B: pick(intIdx)})
			boolIdx = append(boolIdx, int32(len(nodes)-1))
		case choice == 4 && len(boolIdx) >= 1:
			op := OpAnd
			if rng.IntN(2) == 0 {
				op = OpOr
			}
			nodes = append(nodes, Node{Op: op, A: pick(boolIdx), B: pick(boolIdx)})
			boolIdx = append(boolIdx, int32(len(nodes)-1))
		case len(boolIdx) >= 1:
			nodes = append(nodes, Node{Op: OpSelect, A: pick(boolIdx), B: pick(intIdx), C: pick(intIdx)})
			intIdx = append(intIdx, int32(len(nodes)-1))
		default:
			nodes = append(nodes, Node{Op: OpGt, A: pick(intIdx), B: pick(intIdx)})
			boolIdx = append(boolIdx, int32(len(nodes)-1))
		}
	}
	p := &Program{
		Nodes:      nodes,
		NumCols:    numCols,
		FilterNode: -1,
		ValueNode:  -1,
		GroupCol:   -1,
	}
	if len(boolIdx) > 0 && rng.IntN(3) != 0 {
		p.FilterNode = int(pick(boolIdx))
	}
	if rng.IntN(2) == 0 {
		p.Sink = SinkCount
	} else {
		p.Sink = SinkSumI64
		p.ValueNode = int(pick(intIdx))
	}
	return p
}

// TestCrossArchFormalDifferentialFuzz100K executes >100,000 cross-architecture
// emulated and fallback executions verifying bit-exact parity against
// EvalInterpreted across ARM64 (scalar/nonull/NEON), AMD64 (scalar/nonull/AVX2),
// RV64IM (scalar/nonull), and pure-Go fast fallback.
func TestCrossArchFormalDifferentialFuzz100K(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261223, 99991))
	const maxRows = 131 // covers 0..4, 7, 15, 16, 17, 63, 64, 65, 131
	var cols [MaxCols][]int64
	var nulls [MaxCols][]uint64
	edgeVals := []int64{0, 1, -1, 2, -2, 7, 63, 64, -64, 100, -100, math.MinInt64, math.MaxInt64}
	needWords := (maxRows + 63) >> 6
	for c := range MaxCols {
		cols[c] = make([]int64, maxRows)
		nulls[c] = make([]uint64, needWords)
		for r := range maxRows {
			if rng.IntN(4) == 0 {
				cols[c][r] = edgeVals[rng.IntN(len(edgeVals))]
			} else {
				cols[c][r] = rng.Int64N(200) - 50
			}
			if rng.IntN(6) == 0 {
				nulls[c][r>>6] |= 1 << (uint(r) & 63)
			}
		}
	}

	rowSchedule := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 131}
	idxA, idxB := make([]uint32, maxRows), make([]uint32, maxRows)
	gSumA, gCntA := make([]int64, 64), make([]uint64, 64)
	gSumB, gCntB := make([]int64, 64), make([]uint64, 64)
	gMinA, gMaxA := make([]int64, 64), make([]int64, 64)
	gMinB, gMaxB := make([]int64, 64), make([]int64, 64)

	totalExecs := 0
	avx2Execs := 0
	neonExecs := 0
	rvNoNullExecs := 0

	checkParity := func(label string, p *Program, rows int, want EvalResult, inA, inB *EvalInput, got EvalResult) {
		if got != want {
			t.Fatalf("%s rows=%d sink=%d mismatch: got=%+v want=%+v nodes=%+v", label, rows, p.Sink, got, want, p.Nodes)
		}
		if p.Sink == SinkFilterIndices && !slices.Equal(inA.OutIndices[:want.Count], inB.OutIndices[:got.Count]) {
			t.Fatalf("%s rows=%d OutIndices mismatch", label, rows)
		}
		if (p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount) &&
			(!slices.Equal(inA.GroupSums[:p.MaxGroups], inB.GroupSums[:p.MaxGroups]) ||
				!slices.Equal(inA.GroupCounts[:p.MaxGroups], inB.GroupCounts[:p.MaxGroups])) {
			t.Fatalf("%s rows=%d sink=%d filt=%d val=%d grp=%d maxG=%d GroupSums/Counts mismatch:\n  nodes=%+v\n  wantSum=%v gotSum=%v\n  wantCnt=%v gotCnt=%v",
				label, rows, p.Sink, p.FilterNode, p.ValueNode, p.GroupCol, p.MaxGroups, p.Nodes,
				inA.GroupSums[:p.MaxGroups], inB.GroupSums[:p.MaxGroups],
				inA.GroupCounts[:p.MaxGroups], inB.GroupCounts[:p.MaxGroups])
		}
		if p.Sink == SinkGroupMinMaxSumCount &&
			(!slices.Equal(inA.GroupMins[:p.MaxGroups], inB.GroupMins[:p.MaxGroups]) ||
				!slices.Equal(inA.GroupMaxs[:p.MaxGroups], inB.GroupMaxs[:p.MaxGroups])) {
			t.Fatalf("%s rows=%d GroupMins/Maxs mismatch", label, rows)
		}
	}

	makePair := func(p *Program, rows, rowBase int, withNulls bool) (EvalInput, EvalInput) {
		inA := EvalInput{RowCount: rows, RowBase: rowBase, Cols: cols, OutIndices: idxA, GroupSums: gSumA, GroupCounts: gCntA, GroupMins: gMinA, GroupMaxs: gMaxA}
		inB := EvalInput{RowCount: rows, RowBase: rowBase, Cols: cols, OutIndices: idxB, GroupSums: gSumB, GroupCounts: gCntB, GroupMins: gMinB, GroupMaxs: gMaxB}
		if withNulls {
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
		return inA, inB
	}

	// Phase 1: 12,000 SIMD-eligible programs x 9 backends = 108,000 differential checks!
	// (Also guarantees heavy coverage of ARM64 NEON, AMD64 AVX2, RV64IM 4x-unrolled, and fast fallback.)
	for iter := range 12000 {
		p := genSIMDEligibleProgram(rng)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("simd iter %d VerifyIR: %v", iter, err)
		}
		rows := rowSchedule[iter%len(rowSchedule)]
		inA, inB := makePair(p, rows, iter&255, false)
		var want EvalResult
		if err := EvalInterpreted(p, &inA, &want); err != nil {
			t.Fatalf("simd iter %d interp: %v", iter, err)
		}

		// ARM64 scalar + nonull + NEON
		a64S, _, err := EmitARM64(vp)
		if err != nil {
			t.Fatalf("simd iter %d EmitARM64: %v", iter, err)
		}
		a64NN, _, err := EmitARM64NoNull(vp)
		if err != nil {
			t.Fatalf("simd iter %d EmitARM64NoNull: %v", iter, err)
		}
		a64NEON, _, err := EmitARM64NEON(vp)
		if err != nil {
			t.Fatalf("simd iter %d EmitARM64NEON: %v", iter, err)
		}
		// AMD64 scalar + nonull + AVX2
		x64S, err := EmitAMD64(vp)
		if err != nil {
			t.Fatalf("simd iter %d EmitAMD64: %v", iter, err)
		}
		x64NN, err := EmitAMD64NoNull(vp)
		if err != nil {
			t.Fatalf("simd iter %d EmitAMD64NoNull: %v", iter, err)
		}
		x64AVX, err := EmitAMD64AVX2(vp)
		if err != nil {
			t.Fatalf("simd iter %d EmitAMD64AVX2: %v", iter, err)
		}
		// RV64IM scalar + nonull 4x-unrolled
		rvS, _, err := EmitRISCV64(vp)
		if err != nil {
			t.Fatalf("simd iter %d EmitRISCV64: %v", iter, err)
		}
		rvNN, _, err := EmitRISCV64NoNull(vp)
		if err != nil {
			t.Fatalf("simd iter %d EmitRISCV64NoNull: %v", iter, err)
		}

		runA64 := func(name string, w []uint32) {
			var got EvalResult
			mem := newEmuMem(p, &inB, &got)
			if err := runARM64Emu(w, mem); err != nil {
				t.Fatalf("simd iter %d %s trap: %v", iter, name, err)
			}
			mem.syncResult(&got)
			checkParity(name, p, rows, want, &inA, &inB, got)
			totalExecs++
		}
		runX64 := func(name string, code []byte) {
			var got EvalResult
			mem := newEmuMem(p, &inB, &got)
			if err := runAMD64Emu(code, mem); err != nil {
				t.Fatalf("simd iter %d %s trap: %v", iter, name, err)
			}
			mem.syncResult(&got)
			checkParity(name, p, rows, want, &inA, &inB, got)
			totalExecs++
		}
		runRV := func(name string, w []uint32) {
			var got EvalResult
			mem := newEmuMem(p, &inB, &got)
			if err := runRISCV64Emu(w, mem); err != nil {
				t.Fatalf("simd iter %d %s trap: %v", iter, name, err)
			}
			mem.syncResult(&got)
			checkParity(name, p, rows, want, &inA, &inB, got)
			totalExecs++
		}

		runA64("arm64_scalar", a64S)
		runA64("arm64_nonull", a64NN)
		runA64("arm64_neon", a64NEON)
		neonExecs++
		runX64("amd64_scalar", x64S)
		runX64("amd64_nonull", x64NN)
		runX64("amd64_avx2", x64AVX)
		avx2Execs++
		runRV("rv64_scalar", rvS)
		runRV("rv64_nonull", rvNN)
		rvNoNullExecs++

		var gotFB EvalResult
		if evalFallbackFastNoNull(p, &inB, &gotFB) {
			checkParity("fallback_fast", p, rows, want, &inA, &inB, gotFB)
			totalExecs++
		}
	}

	// Phase 2: 2,000 full arbitrary DAG programs (3VL nulls + all sinks + div/mod) x 6 backends = 12,000 checks!
	for iter := range 2000 {
		p := genRandomProgram(rng)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("gen iter %d VerifyIR: %v", iter, err)
		}
		rows := rowSchedule[iter%len(rowSchedule)]
		for pass := range 2 {
			withNulls := pass == 1
			inA, inB := makePair(p, rows, iter&255, withNulls)
			var want EvalResult
			if err := EvalInterpreted(p, &inA, &want); err != nil {
				t.Fatalf("gen iter %d pass %d interp: %v", iter, pass, err)
			}
			if withNulls {
				wA, _, err := EmitARM64(vp)
				if err != nil {
					t.Fatal(err)
				}
				var gotA EvalResult
				mA := newEmuMem(p, &inB, &gotA)
				if err := runARM64Emu(wA, mA); err != nil {
					t.Fatalf("gen iter %d arm64_null trap: %v", iter, err)
				}
				mA.syncResult(&gotA)
				checkParity("arm64_null", p, rows, want, &inA, &inB, gotA)
				totalExecs++

				cX, err := EmitAMD64(vp)
				if err != nil {
					t.Fatal(err)
				}
				var gotX EvalResult
				inB.ColNulls = inA.ColNulls
				clear(gSumB[:max(0, p.MaxGroups)])
				clear(gCntB[:max(0, p.MaxGroups)])
				clear(gMinB[:max(0, p.MaxGroups)])
				clear(gMaxB[:max(0, p.MaxGroups)])
				mX := newEmuMem(p, &inB, &gotX)
				if err := runAMD64Emu(cX, mX); err != nil {
					t.Fatalf("gen iter %d amd64_null trap: %v", iter, err)
				}
				mX.syncResult(&gotX)
				checkParity("amd64_null", p, rows, want, &inA, &inB, gotX)
				totalExecs++

				wR, _, err := EmitRISCV64(vp)
				if err != nil {
					t.Fatal(err)
				}
				var gotR EvalResult
				clear(gSumB[:max(0, p.MaxGroups)])
				clear(gCntB[:max(0, p.MaxGroups)])
				clear(gMinB[:max(0, p.MaxGroups)])
				clear(gMaxB[:max(0, p.MaxGroups)])
				mR := newEmuMem(p, &inB, &gotR)
				if err := runRISCV64Emu(wR, mR); err != nil {
					t.Fatalf("gen iter %d rv64_null trap: %v", iter, err)
				}
				mR.syncResult(&gotR)
				checkParity("rv64_null", p, rows, want, &inA, &inB, gotR)
				totalExecs++
			} else {
				wA, _, err := EmitARM64NoNull(vp)
				if err != nil {
					t.Fatal(err)
				}
				var gotA EvalResult
				mA := newEmuMem(p, &inB, &gotA)
				if err := runARM64Emu(wA, mA); err != nil {
					t.Fatalf("gen iter %d arm64_nn trap: %v", iter, err)
				}
				mA.syncResult(&gotA)
				checkParity("arm64_nn", p, rows, want, &inA, &inB, gotA)
				totalExecs++

				cX, err := EmitAMD64NoNull(vp)
				if err != nil {
					t.Fatal(err)
				}
				var gotX EvalResult
				clear(gSumB[:max(0, p.MaxGroups)])
				clear(gCntB[:max(0, p.MaxGroups)])
				clear(gMinB[:max(0, p.MaxGroups)])
				clear(gMaxB[:max(0, p.MaxGroups)])
				mX := newEmuMem(p, &inB, &gotX)
				if err := runAMD64Emu(cX, mX); err != nil {
					t.Fatalf("gen iter %d amd64_nn trap: %v", iter, err)
				}
				mX.syncResult(&gotX)
				checkParity("amd64_nn", p, rows, want, &inA, &inB, gotX)
				totalExecs++

				wR, _, err := EmitRISCV64NoNull(vp)
				if errors.Is(err, ErrUnsupported) {
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				var gotR EvalResult
				clear(gSumB[:max(0, p.MaxGroups)])
				clear(gCntB[:max(0, p.MaxGroups)])
				clear(gMinB[:max(0, p.MaxGroups)])
				clear(gMaxB[:max(0, p.MaxGroups)])
				mR := newEmuMem(p, &inB, &gotR)
				if err := runRISCV64Emu(wR, mR); err != nil {
					t.Fatalf("gen iter %d rv64_nn trap: %v", iter, err)
				}
				mR.syncResult(&gotR)
				checkParity("rv64_nn", p, rows, want, &inA, &inB, gotR)
				totalExecs++
				rvNoNullExecs++
			}
		}
	}

	if totalExecs < 100_000 {
		t.Fatalf("expected >= 100,000 cross-arch checks, got %d", totalExecs)
	}
	t.Logf("%d cross-arch differential checks passed 100%% (avx2=%d, neon=%d, rv64_nonull=%d)", totalExecs, avx2Execs, neonExecs, rvNoNullExecs)
}

// TestAdversarialMachineCodeAttackMatrix verifies 45+ hostile machine-code
// payloads are rejected BEFORE mprotect/VirtualProtect across AMD64/AVX2,
// ARM64/NEON, and RV64IM.
func TestAdversarialMachineCodeAttackMatrix(t *testing.T) {
	// AMD64 / AVX2 attack payloads (21 payloads)
	amd64Attacks := []struct {
		name string
		code []byte
	}{
		{"empty", nil},
		{"missing_ret", []byte{0x48, 0x31, 0xC0}},
		{"embedded_ret", []byte{0xC3, 0xC3}},
		{"syscall", []byte{0x0F, 0x05, 0xC3}},
		{"int80", []byte{0xCD, 0x80, 0xC3}},
		{"call_rel32", []byte{0xE8, 0, 0, 0, 0, 0xC3}},
		{"indirect_jmp_rax", []byte{0xFF, 0xE0, 0xC3}},
		{"write_r14_g", []byte{0x49, 0xBE, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"write_rbx", []byte{0x48, 0xBB, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"write_rbp", []byte{0x48, 0xBD, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"write_rsp", []byte{0x48, 0xBC, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"write_r12", []byte{0x49, 0xBC, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"write_r13", []byte{0x49, 0xBD, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"write_r15", []byte{0x49, 0xBF, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"write_rdi_immutable", []byte{0x48, 0xBF, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"vex2_forbidden", []byte{0xC5, 0xFC, 0x77, 0xC3}},
		{"avx2_missing_vzeroupper", []byte{0xC4, 0xE1, 0x7D, 0xD4, 0xC0, 0xC3}},                                 // VPADDQ YMM0,YMM0,YMM0; RET
		{"avx2_ymm8_dst", []byte{0xC4, 0x61, 0x7D, 0xD4, 0xC0, 0xC5, 0xF8, 0x77, 0xC3}},                         // VPADDQ YMM8,YMM0,YMM0; VZEROUPPER; RET
		{"avx2_ymm15_src", []byte{0xC4, 0xC1, 0x7D, 0xD4, 0xC7, 0xC5, 0xF8, 0x77, 0xC3}},                        // VPADDQ YMM0,YMM0,YMM15; VZEROUPPER; RET
		{"avx2_bad_vpblendvb_mask", []byte{0xC4, 0xE3, 0x7D, 0x4C, 0xC0, 0x80, 0xC5, 0xF8, 0x77, 0xC3}},         // mask=YMM8
		{"forged_ptr_deref_r9", []byte{0x49, 0xB9, 0, 0, 0, 0, 0, 0, 0, 0, 0x49, 0x8B, 0x81, 0, 0, 0, 0, 0xC3}}, // MOV R9,0; MOV RAX,[R9+0]; RET
		{"mid_inst_jmp_target", []byte{0xE9, 0x02, 0x00, 0x00, 0x00, 0x48, 0x31, 0xC0, 0xC3}},                   // JMP into XOR body
		{"unguarded_back_jcc", []byte{0x0F, 0x8C, 0xFA, 0xFF, 0xFF, 0xFF, 0xC3}},                                // JL self
	}
	for _, tc := range amd64Attacks {
		if err := VerifyAMD64Code(tc.code); err == nil {
			t.Errorf("VerifyAMD64Code(%s) unexpectedly accepted %x", tc.name, tc.code)
		}
	}

	// ARM64 / NEON attack payloads (15 payloads)
	arm64Attacks := []struct {
		name  string
		words []uint32
	}{
		{"empty", nil},
		{"missing_ret", []uint32{0xD2800023}},
		{"early_ret", []uint32{a64RET, a64RET}},
		{"svc", []uint32{0xD4000001, a64RET}},
		{"hvc", []uint32{0xD4000002, a64RET}},
		{"brk", []uint32{0xD4200000, a64RET}},
		{"msr_sys", []uint32{0xD5180000, a64RET}},
		{"bl", []uint32{0x94000001, a64RET}},
		{"br_x16", []uint32{0xD61F0200, a64RET}},
		{"blr_x3", []uint32{0xD63F0060, a64RET}},
		{"write_x28_g", []uint32{0xD280003C, a64RET}},
		{"write_x0_args", []uint32{0xD2800020, a64RET}},
		{"neon_v8_dst", []uint32{0x4EE08408, a64RET}},                  // ADD.2D V8, V0, V0
		{"neon_dup_sp", []uint32{0x4E080FE0, a64RET}},                  // DUP V0.2D, SP
		{"forged_ptr_deref", []uint32{0xD2800063, 0xF9400064, a64RET}}, // MOVZ X3,#3; LDR X4,[X3,#0]
		{"unguarded_back_bcond", []uint32{0x5400000B, a64RET}},         // B.LT self
	}
	for _, tc := range arm64Attacks {
		if err := VerifyARM64Code(tc.words); err == nil {
			t.Errorf("VerifyARM64Code(%s) unexpectedly accepted %x", tc.name, tc.words)
		}
	}

	// RV64IM attack payloads (15 payloads)
	rv64Attacks := []struct {
		name  string
		words []uint32
	}{
		{"empty", nil},
		{"missing_ret", []uint32{rvI(rvOpImm, 0, rvT0, rvZero, 1)}},
		{"early_ret", []uint32{rvRET, rvRET}},
		{"ecall", []uint32{0x00000073, rvRET}},
		{"ebreak", []uint32{0x00100073, rvRET}},
		{"csrrw", []uint32{0x30001073, rvRET}},
		{"jal", []uint32{0x0000006F, rvRET}},
		{"indirect_jalr", []uint32{0x00028067, rvRET}},
		{"write_x27_g", []uint32{rvI(rvOpImm, 0, 27, rvZero, 1), rvRET}},
		{"write_x2_sp", []uint32{rvI(rvOpImm, 0, 2, rvZero, 1), rvRET}},
		{"write_x1_ra", []uint32{rvI(rvOpImm, 0, 1, rvZero, 1), rvRET}},
		{"write_x18_s2", []uint32{rvI(rvOpImm, 0, 18, rvZero, 1), rvRET}},
		{"write_x10_a0", []uint32{rvI(rvOpImm, 0, rvA0, rvZero, 1), rvRET}},
		{"forged_ptr_deref", []uint32{rvI(rvOpImm, 0, rvA6, rvZero, 42), rvI(rvOpLoad, 3, rvT0, rvA6, 0), rvRET}},
		{"unguarded_back_blt", []uint32{rvB(4, rvA1, rvA2, 0), rvRET}},
	}
	for _, tc := range rv64Attacks {
		if err := VerifyRISCV64Code(tc.words); err == nil {
			t.Errorf("VerifyRISCV64Code(%s) unexpectedly accepted %x", tc.name, tc.words)
		}
	}

	total := len(amd64Attacks) + len(arm64Attacks) + len(rv64Attacks)
	t.Logf("all %d adversarial machine-code attack payloads rejected pre-mprotect", total)
}

// TestUnsafeStrictlyIsolated enforces via Go AST parsing that ONLY exec_unix.go
// and exec_windows.go may import "unsafe" inside internal/exprjit/.
func TestUnsafeStrictlyIsolated(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	allowed := map[string]bool{
		"exec_unix.go":    true,
		"exec_windows.go": true,
	}
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Clean(name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			if imp.Path.Value == `"unsafe"` && !allowed[name] {
				t.Errorf("forbidden import \"unsafe\" in %s (strictly confined to exec_unix.go and exec_windows.go)", name)
			}
		}
	}
}

// TestSelfCheckCatchesCorruption confirms VerifyCompiledAgainstOracle fails
// closed on any mismatch (here simulated by returning a mismatched program).
func TestSelfCheckCatchesCorruption(t *testing.T) {
	cache := NewCodeCache(0)
	defer cache.Close()

	pAdd := &Program{
		NumCols:    1,
		Nodes:      []Node{{Op: OpColRef, Col: 0}, {Op: OpConstI64, Imm: 1}, {Op: OpAdd, A: 0, B: 1}},
		FilterNode: -1,
		ValueNode:  2,
		Sink:       SinkSumI64,
	}
	pSub := &Program{
		NumCols:    1,
		Nodes:      []Node{{Op: OpColRef, Col: 0}, {Op: OpConstI64, Imm: 1}, {Op: OpSub, A: 0, B: 1}},
		FilterNode: -1,
		ValueNode:  2,
		Sink:       SinkSumI64,
	}
	cp, err := cache.Compile(pAdd)
	if err != nil {
		t.Fatal(err)
	}
	defer cp.Release()

	vpAdd, err := VerifyIR(pAdd)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyCompiledAgainstOracle(cp, vpAdd); err != nil {
		t.Fatalf("valid compiled program failed oracle self-check: %v", err)
	}
	vpSub, err := VerifyIR(pSub)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyCompiledAgainstOracle(cp, vpSub); err == nil {
		t.Fatalf("expected oracle self-check to reject mismatched program, got nil")
	}
}

// TestFallbackFastNoNullParityAndZeroAlloc verifies the portable 4x-unrolled
// pure-Go fallback matches EvalInterpreted with 0.00 allocs/run warm.
func TestFallbackFastNoNullParityAndZeroAlloc(t *testing.T) {
	const n = 65
	var cols [MaxCols][]int64
	cols[0] = make([]int64, n)
	cols[1] = make([]int64, n)
	for i := range n {
		cols[0][i] = int64(i*7 - 100)
		cols[1][i] = int64(i % 5)
	}
	progs := []*Program{
		{NumCols: 1, Nodes: []Node{{Op: OpColRef, Col: 0}}, FilterNode: -1, ValueNode: 0, Sink: SinkSumI64},
		{NumCols: 2, Nodes: []Node{{Op: OpColRef, Col: 0}, {Op: OpColRef, Col: 1}, {Op: OpGt, A: 0, B: 1}}, FilterNode: 2, ValueNode: -1, Sink: SinkCount},
		{NumCols: 2, Nodes: []Node{{Op: OpColRef, Col: 0}, {Op: OpColRef, Col: 1}, {Op: OpAdd, A: 0, B: 1}}, FilterNode: -1, ValueNode: 2, Sink: SinkSumI64},
		{NumCols: 2, Nodes: []Node{{Op: OpColRef, Col: 0}, {Op: OpColRef, Col: 1}, {Op: OpGt, A: 0, B: 1}}, FilterNode: 2, ValueNode: 0, Sink: SinkSumI64},
	}
	for _, p := range progs {
		for _, rows := range []int{0, 1, 2, 3, 4, 5, 17, 65} {
			inA := EvalInput{RowCount: rows, RowBase: 11, Cols: cols}
			inB := EvalInput{RowCount: rows, RowBase: 11, Cols: cols}
			var want, got EvalResult
			if err := EvalInterpreted(p, &inA, &want); err != nil {
				t.Fatal(err)
			}
			if !evalFallbackFastNoNull(p, &inB, &got) {
				t.Fatalf("expected fallback fast path eligible for sink=%d nodes=%+v", p.Sink, p.Nodes)
			}
			if got != want {
				t.Fatalf("rows=%d sink=%d got=%+v want=%+v", rows, p.Sink, got, want)
			}
		}
		// Warm 0.00 allocs/run check.
		in := EvalInput{RowCount: n, Cols: cols}
		var res EvalResult
		allocs := testing.AllocsPerRun(200, func() {
			res = EvalResult{}
			_ = evalFallbackFastNoNull(p, &in, &res)
		})
		if allocs != 0 {
			t.Fatalf("fallback fast path sink=%d allocated %.2f/run, want 0", p.Sink, allocs)
		}
	}
	// Ensure fast path declines for unsupported sinks and when nulls are present.
	pFilt := &Program{NumCols: 2, Nodes: []Node{{Op: OpColRef, Col: 0}, {Op: OpColRef, Col: 1}, {Op: OpGt, A: 0, B: 1}}, FilterNode: 2, ValueNode: -1, Sink: SinkFilterIndices}
	inFilt := EvalInput{RowCount: 4, Cols: cols, OutIndices: make([]uint32, 4)}
	var res EvalResult
	if evalFallbackFastNoNull(pFilt, &inFilt, &res) {
		t.Fatalf("fallback fast path must decline SinkFilterIndices")
	}
	inNull := EvalInput{RowCount: 4, Cols: cols}
	inNull.ColNulls[0] = []uint64{1}
	if evalFallbackFastNoNull(progs[0], &inNull, &res) {
		t.Fatalf("fallback fast path must decline when ColNulls is non-empty")
	}
}
