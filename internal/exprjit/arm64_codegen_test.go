package exprjit

import (
	"errors"
	"math"
	"testing"
)

func TestARM64AsmBoundsChecks(t *testing.T) {
	cases := []struct {
		name string
		fn   func(a *a64Asm)
	}{
		{"movZ_hw", func(a *a64Asm) { a.movZ(3, 1, 4) }},
		{"movK_hw", func(a *a64Asm) { a.movK(3, 1, 4) }},
		{"movN_hw", func(a *a64Asm) { a.movN(3, 1, 4) }},
		{"addImm_overflow", func(a *a64Asm) { a.addImm(3, 3, 0x1000) }},
		{"subImm_overflow", func(a *a64Asm) { a.subImm(3, 3, 0x1000) }},
		{"cmpImm_overflow", func(a *a64Asm) { a.cmpImm(3, 0x1000) }},
		{"addLSL_shift", func(a *a64Asm) { a.addLSL(3, 3, 4, 64) }},
		{"ldrOff_unaligned", func(a *a64Asm) { a.ldrOff(3, 0, 4) }},
		{"ldrOff_overflow", func(a *a64Asm) { a.ldrOff(3, 0, 0x1000<<3) }},
		{"strOff_unaligned", func(a *a64Asm) { a.strOff(3, 0, 4) }},
		{"ldrQOff_unaligned", func(a *a64Asm) { a.ldrQOff(0, 3, 8) }},
		{"ldrQOff_overflow", func(a *a64Asm) { a.ldrQOff(0, 3, 0x1000<<4) }},
		{"strQOff_unaligned", func(a *a64Asm) { a.strQOff(0, 3, 8) }},
		{"strQOff_overflow", func(a *a64Asm) { a.strQOff(0, 3, 0x1000<<4) }},
		{"ldpOff_unaligned", func(a *a64Asm) { a.ldpOff(3, 4, 5, 4) }},
		{"ldpOff_underflow", func(a *a64Asm) { a.ldpOff(3, 4, 5, -520) }},
		{"ldpOff_overflow", func(a *a64Asm) { a.ldpOff(3, 4, 5, 512) }},
		{"b_overflow", func(a *a64Asm) { a.b(1 << 25) }},
		{"bCond_overflow", func(a *a64Asm) { a.bCond(a64CondEQ, 1<<18) }},
		{"cbz_underflow", func(a *a64Asm) { a.cbz(3, -(1<<18)-1) }},
		{"patch_oob", func(a *a64Asm) { a.patch(0, a64RET) }},
	}
	for _, tc := range cases {
		var a a64Asm
		tc.fn(&a)
		if _, _, err := a.finalize(VerifyARM64Code, tc.name); !errors.Is(err, ErrVerifyRejected) {
			t.Fatalf("%s: expected ErrVerifyRejected, got %v", tc.name, err)
		}
	}
}

func TestARM64VerifyNewEncodingsAndPackedBackBranch(t *testing.T) {
	// Reject STR Q touching V8..V31.
	if err := VerifyARM64Code([]uint32{0x3D800068, a64RET}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected STR Q V8 rejection, got %v", err)
	}
	// Reject STR Q with untrusted base X3.
	if err := VerifyARM64Code([]uint32{0x3D800060, a64RET}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected STR Q untrusted base rejection, got %v", err)
	}
	// Reject FSQRT.2D touching V8.
	if err := VerifyARM64Code([]uint32{0x6EE1F808, a64RET}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected FSQRT.2D V8 rejection, got %v", err)
	}
	// Reject FSQRT.2D reading V8.
	if err := VerifyARM64Code([]uint32{0x6EE1F900, a64RET}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected FSQRT.2D Rn=V8 rejection, got %v", err)
	}
	// Reject unguarded backward B.LT in VerifyARM64PackedCode.
	if err := VerifyARM64PackedCode([]uint32{0x54000000 | a64CondLT, a64RET}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected packed unguarded backward branch rejection, got %v", err)
	}
}

func TestARM64NEONExpandedBetweenAndProjections(t *testing.T) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	c0 := make([]int64, 1025)
	c1 := make([]int64, 1025)
	f0 := make([]float64, 1025)
	edges := []int64{math.MinInt64, math.MinInt64 + 1, -101, -100, -1, 0, 1, 99, 100, 101, math.MaxInt64 - 1, math.MaxInt64}
	fEdges := []float64{math.Copysign(0, -1), 0, 1, 4, 9, -1, math.Inf(1), math.Inf(-1), math.NaN(), 2.5}
	for i := range c0 {
		if i < len(edges) {
			c0[i] = edges[i]
		} else {
			c0[i] = int64((i*73)%500) - 250
		}
		c1[i] = int64((i*41)%500) - 250
		if i < len(fEdges) {
			f0[i] = fEdges[i]
		} else {
			f0[i] = float64(i) * 0.5
		}
	}

	intPrograms := []struct {
		name string
		p    *Program
	}{
		{
			name: "between_and_gt_sum",
			p: &Program{
				NumCols: 2, FilterNode: 7, ValueNode: 0, Sink: SinkSumI64,
				Nodes: []Node{
					ColRef(0), ColRef(1),
					ConstI64(-100), ConstI64(100), Ternary(OpBetween, 0, 2, 3),
					ConstI64(0), Binary(OpGt, 1, 5),
					Binary(OpAnd, 4, 6),
				},
			},
		},
		{
			name: "between_zero_lo_count",
			p: &Program{
				NumCols: 1, FilterNode: 3, ValueNode: -1, Sink: SinkCount,
				Nodes: []Node{
					ColRef(0), ConstI64(0), ConstI64(100), Ternary(OpBetween, 0, 1, 2),
				},
			},
		},
		{
			name: "between_empty_lo_gt_hi",
			p: &Program{
				NumCols: 1, FilterNode: 3, ValueNode: 0, Sink: SinkSumI64,
				Nodes: []Node{
					ColRef(0), ConstI64(100), ConstI64(-100), Ternary(OpBetween, 0, 1, 2),
				},
			},
		},
		{
			name: "between_full_int64_span",
			p: &Program{
				NumCols: 1, FilterNode: 3, ValueNode: -1, Sink: SinkCount,
				Nodes: []Node{
					ColRef(0), ConstI64(math.MinInt64), ConstI64(math.MaxInt64), Ternary(OpBetween, 0, 1, 2),
				},
			},
		},
		{
			name: "project_i64_add",
			p: &Program{
				NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkProjectI64,
				Nodes: []Node{ColRef(0), ColRef(1), Binary(OpAdd, 0, 1)},
			},
		},
	}

	for _, tc := range intPrograms {
		vp, err := VerifyIR(tc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		if !EligibleForARM64NEON(vp) {
			t.Fatalf("%s expected EligibleForARM64NEON", tc.name)
		}
		wNeon, _, err := EmitARM64NEON(vp)
		if err != nil {
			t.Fatalf("%s EmitARM64NEON: %v", tc.name, err)
		}
		cp, err := cache.Compile(tc.p)
		if err != nil {
			t.Fatalf("%s Compile: %v", tc.name, err)
		}
		for _, rows := range []int{0, 1, 2, 3, 4, 5, 7, 12, 64, 65, 1025} {
			inRef := EvalInput{RowCount: rows, Cols: [MaxCols][]int64{c0, c1}, OutI64: make([]int64, rows)}
			inEmu := EvalInput{RowCount: rows, Cols: [MaxCols][]int64{c0, c1}, OutI64: make([]int64, rows)}
			inJIT := EvalInput{RowCount: rows, Cols: [MaxCols][]int64{c0, c1}, OutI64: make([]int64, rows)}
			var rRef, rEmu, rJIT EvalResult
			if err := EvalInterpreted(tc.p, &inRef, &rRef); err != nil {
				t.Fatalf("%s rows=%d interp: %v", tc.name, rows, err)
			}
			mem := newEmuMem(tc.p, &inEmu, &rEmu)
			if err := runARM64Emu(wNeon, mem); err != nil {
				t.Fatalf("%s rows=%d emu: %v", tc.name, rows, err)
			}
			mem.syncResult(&rEmu)
			if err := cp.Eval(&inJIT, &rJIT); err != nil {
				t.Fatalf("%s rows=%d jit: %v", tc.name, rows, err)
			}
			if rRef != rEmu || rRef != rJIT {
				t.Fatalf("%s rows=%d mismatch: ref=%+v emu=%+v jit=%+v", tc.name, rows, rRef, rEmu, rJIT)
			}
			if tc.p.Sink == SinkProjectI64 {
				for i := range rows {
					if inRef.OutI64[i] != inEmu.OutI64[i] || inRef.OutI64[i] != inJIT.OutI64[i] {
						t.Fatalf("%s rows=%d out[%d]: ref=%d emu=%d jit=%d", tc.name, rows, i, inRef.OutI64[i], inEmu.OutI64[i], inJIT.OutI64[i])
					}
				}
			}
		}
		cp.Release()
	}

	// Float64 NEON FSQRT projection (including -0.0, -1.0, +Inf, -Inf, NaN).
	pSqrt := &Program{
		NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkProjectF64,
		Nodes: []Node{F64ColRef(0), Unary(OpF64Sqrt, 0)},
	}
	vpSqrt, err := VerifyIR(pSqrt)
	if err != nil {
		t.Fatal(err)
	}
	if !EligibleForARM64F64NEON(vpSqrt) {
		t.Fatal("expected OpF64Sqrt SinkProjectF64 eligible for ARM64 F64 NEON")
	}
	wSqrt, _, err := EmitARM64F64NEON(vpSqrt)
	if err != nil {
		t.Fatalf("EmitARM64F64NEON sqrt: %v", err)
	}
	cpSqrt, err := cache.Compile(pSqrt)
	if err != nil {
		t.Fatalf("Compile sqrt: %v", err)
	}
	defer cpSqrt.Release()
	for _, rows := range []int{0, 1, 2, 3, 4, 5, 10, 64, 65, 1025} {
		inRef := EvalInput{RowCount: rows, F64Cols: [MaxCols][]float64{f0}, OutF64: make([]float64, rows)}
		inEmu := EvalInput{RowCount: rows, F64Cols: [MaxCols][]float64{f0}, OutF64: make([]float64, rows)}
		inJIT := EvalInput{RowCount: rows, F64Cols: [MaxCols][]float64{f0}, OutF64: make([]float64, rows)}
		var rRef, rEmu, rJIT EvalResult
		if err := EvalInterpreted(pSqrt, &inRef, &rRef); err != nil {
			t.Fatal(err)
		}
		mem := newEmuMem(pSqrt, &inEmu, &rEmu)
		if err := runARM64Emu(wSqrt, mem); err != nil {
			t.Fatalf("sqrt rows=%d emu: %v", rows, err)
		}
		mem.syncResult(&rEmu)
		if err := cpSqrt.Eval(&inJIT, &rJIT); err != nil {
			t.Fatalf("sqrt rows=%d jit: %v", rows, err)
		}
		if rRef.Count != rEmu.Count || rRef.Count != rJIT.Count {
			t.Fatalf("sqrt rows=%d count mismatch: ref=%d emu=%d jit=%d", rows, rRef.Count, rEmu.Count, rJIT.Count)
		}
		for i := range rows {
			rb := math.Float64bits(inRef.OutF64[i])
			eb := math.Float64bits(inEmu.OutF64[i])
			jb := math.Float64bits(inJIT.OutF64[i])
			if math.IsNaN(inRef.OutF64[i]) {
				if !math.IsNaN(inEmu.OutF64[i]) || !math.IsNaN(inJIT.OutF64[i]) {
					t.Fatalf("sqrt rows=%d out[%d]: want NaN, got emu=%v jit=%v", rows, i, inEmu.OutF64[i], inJIT.OutF64[i])
				}
				continue
			}
			if rb != eb || rb != jb {
				t.Fatalf("sqrt rows=%d out[%d]: ref=%x emu=%x jit=%x", rows, i, rb, eb, jb)
			}
		}
	}
}

func TestARM64NoNullBitmaskBatchingAndSwappedConst(t *testing.T) {
	c0 := make([]int64, 1025)
	c1 := make([]int64, 1025)
	for i := range c0 {
		c0[i] = int64(i % 7)
		c1[i] = int64(i % 3)
	}
	pBM := &Program{
		NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkFilterBitmask,
		Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)},
	}
	vpBM, err := VerifyIR(pBM)
	if err != nil {
		t.Fatal(err)
	}
	wBM, _, err := EmitARM64NoNull(vpBM)
	if err != nil {
		t.Fatal(err)
	}
	for _, rows := range []int{0, 1, 3, 4, 5, 10, 63, 64, 65, 68, 70, 127, 128, 129, 1025} {
		nw := (rows + 63) >> 6
		inRef := EvalInput{RowCount: rows, Cols: [MaxCols][]int64{c0, c1}, OutBitmask: make([]uint64, nw)}
		inEmu := EvalInput{RowCount: rows, Cols: [MaxCols][]int64{c0, c1}, OutBitmask: make([]uint64, nw)}
		var rRef, rEmu EvalResult
		if err := EvalInterpreted(pBM, &inRef, &rRef); err != nil {
			t.Fatal(err)
		}
		mem := newEmuMem(pBM, &inEmu, &rEmu)
		if err := runARM64Emu(wBM, mem); err != nil {
			t.Fatalf("bitmask rows=%d emu: %v", rows, err)
		}
		mem.syncResult(&rEmu)
		if rRef.Count != rEmu.Count {
			t.Fatalf("bitmask rows=%d count mismatch: ref=%d emu=%d", rows, rRef.Count, rEmu.Count)
		}
		for w := range nw {
			if inRef.OutBitmask[w] != inEmu.OutBitmask[w] {
				t.Fatalf("bitmask rows=%d word[%d]: ref=%#x emu=%#x", rows, w, inRef.OutBitmask[w], inEmu.OutBitmask[w])
			}
		}
	}

	// Swapped constant comparison: 3 < c0 (const on left) + OpDivConst.
	pSwap := &Program{
		NumCols: 1, FilterNode: 2, ValueNode: 3, Sink: SinkSumI64,
		Nodes: []Node{
			ColRef(0),
			ConstI64(3),
			Binary(OpLt, 1, 0),
			Node{Op: OpDivConst, A: 0, B: -1, C: -1, Imm: 3},
		},
	}
	vpSwap, err := VerifyIR(pSwap)
	if err != nil {
		t.Fatal(err)
	}
	wSwap, _, err := EmitARM64NoNull(vpSwap)
	if err != nil {
		t.Fatal(err)
	}
	in := EvalInput{RowCount: 65, Cols: [MaxCols][]int64{c0}}
	var rRef, rEmu EvalResult
	if err := EvalInterpreted(pSwap, &in, &rRef); err != nil {
		t.Fatal(err)
	}
	mem := newEmuMem(pSwap, &in, &rEmu)
	if err := runARM64Emu(wSwap, mem); err != nil {
		t.Fatal(err)
	}
	mem.syncResult(&rEmu)
	if rRef != rEmu {
		t.Fatalf("swapped const mismatch: ref=%+v emu=%+v", rRef, rEmu)
	}
}
