package proofs

import (
	"bytes"
	"math"
	"testing"

	exprjit "github.com/thesyncim/vibeexpr"
)

func i64Prog(sink exprjit.SinkKind, nodes []exprjit.Node, filt, val int) exprjit.Program {
	return exprjit.Program{
		NumCols:    2,
		Nodes:      nodes,
		FilterNode: filt,
		ValueNode:  val,
		GroupCol:   -1,
		Sink:       sink,
		FloatMode:  exprjit.FloatStrict,
	}
}

func f64Prog(sink exprjit.SinkKind, nodes []exprjit.Node, filt, val int) exprjit.Program {
	return exprjit.Program{
		NumCols:    2,
		Nodes:      nodes,
		FilterNode: filt,
		ValueNode:  val,
		GroupCol:   -1,
		Sink:       sink,
		FloatMode:  exprjit.FloatStrict,
	}
}

// TestAllSimpleJITOpsEmitAndVerifyAllArchs verifies every simple integer, 3VL,
// bitset, hash, param, float64, and conversion JIT operation across ALL
// architectures:
//   - ARM64 scalar (EmitARM64 / EmitARM64F64)
//   - ARM64 NEON SIMD (EmitARM64NEON / EmitARM64F64NEON when eligible)
//   - AMD64 scalar (EmitAMD64 / EmitAMD64F64)
//   - AMD64 AVX2 SIMD (EmitAMD64AVX2 / EmitAMD64F64AVX2 when eligible)
//   - Host native InstantJITExecutor vs EvalInterpreted bit-exact parity
//     across boundary values (0, 1, -1, MinInt64, MaxInt64, -0.0, +0.0, NaN, ±Inf, NULL).
func TestAllSimpleJITOpsEmitAndVerifyAllArchs(t *testing.T) {
	c0 := exprjit.ColRef(0)
	c1 := exprjit.ColRef(1)
	k1 := exprjit.ConstI64(1)
	k3 := exprjit.ConstI64(3)
	k7 := exprjit.ConstI64(7)
	f0 := exprjit.F64ColRef(0)
	f1 := exprjit.F64ColRef(1)
	fk := exprjit.F64Const(2.5)
	fkHi := exprjit.F64Const(10.0)

	type opCase struct {
		name    string
		isFloat bool
		prog    exprjit.Program
	}

	cases := []opCase{
		// Integer / bitwise / shift / unary / arithmetic / hash / bitset / param ops
		{"OpColRef", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0}, -1, 0)},
		{"OpConstI64", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{k7}, -1, 0)},
		{"OpParamI64", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{exprjit.ParamI64(0)}, -1, 0)},
		{"OpAdd", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpAdd, 0, 1)}, -1, 2)},
		{"OpSub", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpSub, 0, 1)}, -1, 2)},
		{"OpMul", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpMul, 0, 1)}, -1, 2)},
		{"OpBitAnd", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpBitAnd, 0, 1)}, -1, 2)},
		{"OpBitOr", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpBitOr, 0, 1)}, -1, 2)},
		{"OpBitXor", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpBitXor, 0, 1)}, -1, 2)},
		{"OpShl", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, k3, exprjit.Binary(exprjit.OpShl, 0, 1)}, -1, 2)},
		{"OpShr", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, k3, exprjit.Binary(exprjit.OpShr, 0, 1)}, -1, 2)},
		{"OpNeg", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, exprjit.Unary(exprjit.OpNeg, 0)}, -1, 1)},
		{"OpAbs", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, exprjit.Unary(exprjit.OpAbs, 0)}, -1, 1)},
		{"OpMin2", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpMin2, 0, 1)}, -1, 2)},
		{"OpMax2", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpMax2, 0, 1)}, -1, 2)},
		{"OpDivConst", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, {Op: exprjit.OpDivConst, A: 0, B: -1, C: -1, Imm: 7}}, -1, 1)},
		{"OpModConst", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, {Op: exprjit.OpModConst, A: 0, B: -1, C: -1, Imm: 7}}, -1, 1)},
		{"OpInBitset64", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, exprjit.InBitset64(0, -2, 0b10101)}, 1, -1)},
		{"OpHashMix64", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, exprjit.Unary(exprjit.OpHashMix64, 0)}, -1, 1)},
		{"OpPrefixEq", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpPrefixEq, 0, 1)}, 2, -1)},
		{"OpPrefixLt", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpPrefixLt, 0, 1)}, 2, -1)},

		// Integer comparisons & 3VL logic / conditionals
		{"OpEq", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpEq, 0, 1)}, 2, -1)},
		{"OpNe", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpNe, 0, 1)}, 2, -1)},
		{"OpLt", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpLt, 0, 1)}, 2, -1)},
		{"OpLe", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpLe, 0, 1)}, 2, -1)},
		{"OpGt", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpGt, 0, 1)}, 2, -1)},
		{"OpGe", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpGe, 0, 1)}, 2, -1)},
		{"OpBetween", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, k1, k7, exprjit.Ternary(exprjit.OpBetween, 0, 1, 2)}, 3, -1)},
		{"OpAnd", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, k1, exprjit.Binary(exprjit.OpGt, 0, 2), exprjit.Binary(exprjit.OpLt, 1, 2), exprjit.Binary(exprjit.OpAnd, 3, 4)}, 5, -1)},
		{"OpOr", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, k1, exprjit.Binary(exprjit.OpGt, 0, 2), exprjit.Binary(exprjit.OpLt, 1, 2), exprjit.Binary(exprjit.OpOr, 3, 4)}, 5, -1)},
		{"OpNot", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, k1, exprjit.Binary(exprjit.OpEq, 0, 1), exprjit.Unary(exprjit.OpNot, 2)}, 3, -1)},
		{"OpSelect", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, k1, exprjit.Binary(exprjit.OpGt, 0, 1), c0, c1, exprjit.Ternary(exprjit.OpSelect, 2, 3, 4)}, -1, 5)},
		{"OpCoalesce", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpCoalesce, 0, 1)}, -1, 2)},
		{"OpNullIf", false, i64Prog(exprjit.SinkProjectI64, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpNullIf, 0, 1)}, -1, 2)},
		{"OpIsNull", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, exprjit.Unary(exprjit.OpIsNull, 0)}, 1, -1)},
		{"OpIsNotNull", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, exprjit.Unary(exprjit.OpIsNotNull, 0)}, 1, -1)},
		{"OpIsDistinctFrom", false, i64Prog(exprjit.SinkFilterIndices, []exprjit.Node{c0, c1, exprjit.Binary(exprjit.OpIsDistinctFrom, 0, 1)}, 2, -1)},

		// Float64 arithmetic, unary, comparisons, 3VL conditionals, and conversions
		{"OpF64ColRef", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0}, -1, 0)},
		{"OpF64Const", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{fk}, -1, 0)},
		{"OpParamF64", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{exprjit.ParamF64(0)}, -1, 0)},
		{"OpF64Add", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Add, 0, 1)}, -1, 2)},
		{"OpF64Sub", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Sub, 0, 1)}, -1, 2)},
		{"OpF64Mul", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Mul, 0, 1)}, -1, 2)},
		{"OpF64Div", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Div, 0, 1)}, -1, 2)},
		{"OpF64Neg", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, exprjit.Unary(exprjit.OpF64Neg, 0)}, -1, 1)},
		{"OpF64Abs", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, exprjit.Unary(exprjit.OpF64Abs, 0)}, -1, 1)},
		{"OpF64Sqrt", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, exprjit.Unary(exprjit.OpF64Abs, 0), exprjit.Unary(exprjit.OpF64Sqrt, 1)}, -1, 2)},
		{"OpF64Min2", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Min2, 0, 1)}, -1, 2)},
		{"OpF64Max2", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Max2, 0, 1)}, -1, 2)},
		{"OpF64Eq", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Eq, 0, 1)}, 2, -1)},
		{"OpF64Ne", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Ne, 0, 1)}, 2, -1)},
		{"OpF64Lt", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Lt, 0, 1)}, 2, -1)},
		{"OpF64Le", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Le, 0, 1)}, 2, -1)},
		{"OpF64Gt", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Gt, 0, 1)}, 2, -1)},
		{"OpF64Ge", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Ge, 0, 1)}, 2, -1)},
		{"OpF64Between", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, fk, fkHi, exprjit.Ternary(exprjit.OpF64Between, 0, 1, 2)}, 3, -1)},
		{"OpF64Select", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Gt, 0, 1), f0, f1, exprjit.Ternary(exprjit.OpF64Select, 2, 3, 4)}, -1, 5)},
		{"OpF64Coalesce", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{f0, f1, exprjit.Binary(exprjit.OpF64Coalesce, 0, 1)}, -1, 2)},
		{"OpF64IsNull", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, exprjit.Unary(exprjit.OpF64IsNull, 0)}, 1, -1)},
		{"OpF64IsNotNull", true, f64Prog(exprjit.SinkFilterIndices, []exprjit.Node{f0, exprjit.Unary(exprjit.OpF64IsNotNull, 0)}, 1, -1)},
		{"OpI64ToF64", true, f64Prog(exprjit.SinkProjectF64, []exprjit.Node{c0, exprjit.Unary(exprjit.OpI64ToF64, 0)}, -1, 1)},
		{"OpF64ToI64Trunc", true, f64Prog(exprjit.SinkProjectI64, []exprjit.Node{f0, exprjit.Unary(exprjit.OpF64ToI64Trunc, 0)}, -1, 1)},
	}

	// Edge-value dataset (incl. NULLs, MinInt64/MaxInt64, ±0.0, NaN, ±Inf)
	const n = 16
	iCol0 := []int64{0, 1, -1, 2, -2, 7, -7, 42, -42, 100, -100, math.MinInt64, math.MaxInt64, math.MinInt64 + 1, math.MaxInt64 - 1, 0}
	iCol1 := []int64{0, -1, 1, 7, -7, 2, -2, 42, 0, -100, 100, 1, -1, math.MaxInt64, math.MinInt64, 5}
	fCol0 := []float64{0.0, math.Copysign(0.0, -1), 1.0, -1.0, 2.5, -2.5, 10.0, -10.0, 1e6, -1e6, math.Inf(1), math.Inf(-1), math.NaN(), 3.0, 4.0, 0.0}
	fCol1 := []float64{0.0, 0.0, -1.0, 1.0, 2.5, 0.5, 10.0, 2.0, -1e6, 1e6, math.Inf(-1), math.Inf(1), 1.0, math.NaN(), 0.0, -0.0}
	null0 := []uint64{1 << 15}
	null1 := []uint64{1 << 14}

	jit, err := exprjit.NewInstantJITExecutor(nil)
	if err != nil {
		t.Fatalf("NewInstantJITExecutor: %v", err)
	}
	defer func() { _ = jit.Close() }()

	arm64SIMD, amd64SIMD, amd64AVX512 := 0, 0, 0
	for _, tc := range cases {
		vp, err := exprjit.VerifyIR(&tc.prog)
		if err != nil {
			t.Fatalf("[%s] VerifyIR: %v", tc.name, err)
		}

		// 1. Emit & verify ARM64 scalar + NEON (when eligible)
		if tc.isFloat {
			w, _, err := vp.EmitARM64F64()
			if err != nil || len(w) == 0 {
				t.Fatalf("[%s] EmitARM64F64 failed: len=%d err=%v", tc.name, len(w), err)
			}
			if vp.EligibleForARM64F64NEON() {
				wn, _, err := vp.EmitARM64F64NEON()
				if err != nil || len(wn) == 0 {
					t.Fatalf("[%s] EmitARM64F64NEON failed: len=%d err=%v", tc.name, len(wn), err)
				}
				arm64SIMD++
			}
		} else {
			w, _, err := vp.EmitARM64()
			if err != nil || len(w) == 0 {
				t.Fatalf("[%s] EmitARM64 failed: len=%d err=%v", tc.name, len(w), err)
			}
			if wn, _, err := vp.EmitARM64NEON(); err == nil && len(wn) > 0 {
				arm64SIMD++
			}
		}

		// 2. Emit & verify AMD64 scalar + AVX2 (when eligible)
		if tc.isFloat {
			b, err := vp.EmitAMD64F64()
			if err != nil || len(b) == 0 {
				t.Fatalf("[%s] EmitAMD64F64 failed: len=%d err=%v", tc.name, len(b), err)
			}
			if vp.EligibleForAMD64F64AVX2() {
				ba, err := vp.EmitAMD64F64AVX2()
				if err != nil || len(ba) == 0 {
					t.Fatalf("[%s] EmitAMD64F64AVX2 failed: len=%d err=%v", tc.name, len(ba), err)
				}
				amd64SIMD++
			}
		} else {
			b, err := vp.EmitAMD64()
			if err != nil || len(b) == 0 {
				t.Fatalf("[%s] EmitAMD64 failed: len=%d err=%v", tc.name, len(b), err)
			}
			if vp.EligibleForAMD64AVX2() {
				ba, err := vp.EmitAMD64AVX2()
				if err != nil || len(ba) == 0 {
					t.Fatalf("[%s] EmitAMD64AVX2 failed: len=%d err=%v", tc.name, len(ba), err)
				}
				amd64SIMD++
			}
			if vp.EligibleForAMD64AVX512() {
				b512, err := vp.EmitAMD64AVX512()
				if err != nil || len(b512) == 0 {
					t.Fatalf("[%s] EmitAMD64AVX512 failed: len=%d err=%v", tc.name, len(b512), err)
				}
				amd64AVX512++
			}
		}

		// 3. Bit-exact parity: EvalInterpreted vs host native InstantJITExecutor
		makeInput := func() (*exprjit.EvalInput, []uint32, []int64, []float64, []uint64) {
			idx := make([]uint32, n)
			oi := make([]int64, n)
			of := make([]float64, n)
			on := make([]uint64, 1)
			in := &exprjit.EvalInput{
				RowCount:   n,
				OutIndices: idx,
				OutI64:     oi,
				OutF64:     of,
				OutNulls:   on,
			}
			if tc.name == "OpI64ToF64" {
				in.Cols[0] = iCol0
				in.ColNulls[0] = null0
			} else if tc.isFloat {
				in.F64Cols[0] = fCol0
				in.F64Cols[1] = fCol1
				in.ColNulls[0] = null0
				in.ColNulls[1] = null1
				in.ParamsF64[0] = 3.5
			} else {
				in.Cols[0] = iCol0
				in.Cols[1] = iCol1
				in.ColNulls[0] = null0
				in.ColNulls[1] = null1
				in.ParamsI64[0] = 42
			}
			return in, idx, oi, of, on
		}

		inI, idxI, oiI, ofI, onI := makeInput()
		var resI exprjit.EvalResult
		if err := exprjit.EvalInterpreted(&tc.prog, inI, &resI); err != nil {
			t.Fatalf("[%s] EvalInterpreted: %v", tc.name, err)
		}
		inJ, idxJ, oiJ, ofJ, onJ := makeInput()
		var resJ exprjit.EvalResult
		if err := jit.Eval(&tc.prog, inJ, &resJ); err != nil {
			t.Fatalf("[%s] InstantJIT.Eval: %v", tc.name, err)
		}
		if resI.Count != resJ.Count {
			t.Fatalf("[%s] Count mismatch: interp=%d jit=%d", tc.name, resI.Count, resJ.Count)
		}
		switch tc.prog.Sink {
		case exprjit.SinkFilterIndices:
			for k := range resI.Count {
				if idxI[k] != idxJ[k] {
					t.Fatalf("[%s] idx[%d] mismatch: interp=%d jit=%d", tc.name, k, idxI[k], idxJ[k])
				}
			}
		case exprjit.SinkProjectI64:
			if onI[0] != onJ[0] {
				t.Fatalf("[%s] nullmask mismatch: interp=%#x jit=%#x", tc.name, onI[0], onJ[0])
			}
			for r := range n {
				if (onI[0]>>r)&1 == 0 && oiI[r] != oiJ[r] {
					t.Fatalf("[%s] row %d i64 mismatch: interp=%d jit=%d", tc.name, r, oiI[r], oiJ[r])
				}
			}
		case exprjit.SinkProjectF64:
			if onI[0] != onJ[0] {
				t.Fatalf("[%s] nullmask mismatch: interp=%#x jit=%#x", tc.name, onI[0], onJ[0])
			}
			for r := range n {
				if (onI[0]>>r)&1 == 1 {
					continue
				}
				bi, bj := math.Float64bits(ofI[r]), math.Float64bits(ofJ[r])
				if math.IsNaN(ofI[r]) && math.IsNaN(ofJ[r]) {
					continue
				}
				if bi != bj {
					t.Fatalf("[%s] row %d f64 mismatch: interp=%v (%#x) jit=%v (%#x)", tc.name, r, ofI[r], bi, ofJ[r], bj)
				}
			}
		}
	}

	t.Logf("verified %d/%d simple JIT ops on ARM64 + AMD64 scalar (NEON=%d, AVX2=%d, AVX512=%d SIMD) + bit-exact host JIT vs interpreter parity",
		len(cases), len(cases), arm64SIMD, amd64SIMD, amd64AVX512)
}

func TestWireBinaryNoNullEmitAndVerifyAllArchs(t *testing.T) {
	schemas := []struct {
		name  string
		specs []exprjit.WireColSpec
	}{
		{
			name:  "int64_only",
			specs: []exprjit.WireColSpec{{Kind: exprjit.WireColInt64, ColIdx: 0}, {Kind: exprjit.WireColInt64, ColIdx: 1}},
		},
		{
			name:  "float64_only",
			specs: []exprjit.WireColSpec{{Kind: exprjit.WireColFloat64, ColIdx: 0}, {Kind: exprjit.WireColFloat64, ColIdx: 1}},
		},
		{
			name:  "bool_only",
			specs: []exprjit.WireColSpec{{Kind: exprjit.WireColBool, ColIdx: 0}, {Kind: exprjit.WireColBool, ColIdx: 1}},
		},
		{
			name: "mixed",
			specs: []exprjit.WireColSpec{
				{Kind: exprjit.WireColInt64, ColIdx: 0},
				{Kind: exprjit.WireColFloat64, ColIdx: 1},
				{Kind: exprjit.WireColBool, ColIdx: 2},
			},
		},
		{
			name: "int4_int2",
			specs: []exprjit.WireColSpec{
				{Kind: exprjit.WireColInt64, ColIdx: 0},
				{Kind: exprjit.WireColInt4, ColIdx: 1},
				{Kind: exprjit.WireColInt2, ColIdx: 2},
				{Kind: exprjit.WireColBool, ColIdx: 3},
			},
		},
	}

	const rows = 16
	i0 := make([]int64, rows)
	i1 := make([]int64, rows)
	i2 := make([]int64, rows)
	f0 := make([]float64, rows)
	f1 := make([]float64, rows)
	for r := range rows {
		i0[r] = int64(r*17 - 100)
		i1[r] = int64(r * 1000)
		i2[r] = int64(r & 1)
		f0[r] = float64(r) * 1.25
		f1[r] = float64(-r) * 0.5
	}

	for _, sc := range schemas {
		t.Run(sc.name, func(t *testing.T) {
			a64, _, err := exprjit.EmitARM64WireBinaryNoNull(sc.specs)
			if err != nil || len(a64) == 0 {
				t.Fatalf("EmitARM64WireBinaryNoNull(%s) failed: len=%d err=%v", sc.name, len(a64), err)
			}
			x64, err := exprjit.EmitAMD64WireBinaryNoNull(sc.specs)
			if err != nil || len(x64) == 0 {
				t.Fatalf("EmitAMD64WireBinaryNoNull(%s) failed: len=%d err=%v", sc.name, len(x64), err)
			}
			cw, err := exprjit.CompileWireBinary(sc.specs)
			if err != nil {
				t.Fatalf("CompileWireBinary(%s): %v", sc.name, err)
			}
			defer func() { _ = cw.Close() }()

			maxBytes := int(cw.Plan().MaxRowBytes()) * rows
			makeIn := func(out []byte) exprjit.WireBinaryInput {
				in := exprjit.WireBinaryInput{RowCount: rows, Out: out}
				switch sc.name {
				case "int64_only":
					in.Cols[0], in.Cols[1] = i0, i1
				case "float64_only":
					in.F64Cols[0], in.F64Cols[1] = f0, f1
				case "bool_only":
					in.Cols[0], in.Cols[1] = i2, i2
				case "mixed":
					in.Cols[0], in.F64Cols[1], in.Cols[2] = i0, f1, i2
				case "int4_int2":
					in.Cols[0], in.Cols[1], in.Cols[2], in.Cols[3] = i0, i1, i0, i2
				}
				return in
			}

			a64Null, _, err := exprjit.EmitARM64WireBinary(sc.specs)
			if err != nil || len(a64Null) == 0 {
				t.Fatalf("EmitARM64WireBinary(%s) failed: len=%d err=%v", sc.name, len(a64Null), err)
			}
			x64Null, err := exprjit.EmitAMD64WireBinary(sc.specs)
			if err != nil || len(x64Null) == 0 {
				t.Fatalf("EmitAMD64WireBinary(%s) failed: len=%d err=%v", sc.name, len(x64Null), err)
			}

			gotBuf := make([]byte, maxBytes)
			wantBuf := make([]byte, maxBytes)
			inGot := makeIn(gotBuf)
			inWant := makeIn(wantBuf)
			nGot, err := cw.Emit(&inGot)
			if err != nil {
				t.Fatalf("CompileWireBinary.Emit: %v", err)
			}
			nWant, err := exprjit.EvalWireBinaryFallback(sc.specs, &inWant)
			if err != nil {
				t.Fatalf("EvalWireBinaryFallback: %v", err)
			}
			if nGot != nWant || !bytes.Equal(gotBuf[:nGot], wantBuf[:nWant]) {
				t.Fatalf("wire binary mismatch: gotLen=%d wantLen=%d", nGot, nWant)
			}
		})
	}
}

func TestStrViewHashProbeEmitAndVerifyAllArchs(t *testing.T) {
	prog := exprjit.Program{
		NumCols: 0,
		Nodes: []exprjit.Node{
			exprjit.StrViewHashProbe(0, 0),
		},
		FilterNode: 0,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkFilterIndices,
		FloatMode:  exprjit.FloatStrict,
	}
	vp, err := exprjit.VerifyIR(&prog)
	if err != nil {
		t.Fatalf("VerifyIR: %v", err)
	}
	a64, _, err := vp.EmitARM64()
	if err != nil || len(a64) == 0 {
		t.Fatalf("EmitARM64 failed: len=%d err=%v", len(a64), err)
	}
	if err := exprjit.VerifyARM64Code(a64); err != nil {
		t.Fatalf("VerifyARM64Code rejected OpStrViewHashProbe: %v", err)
	}
	x64, err := vp.EmitAMD64()
	if err != nil || len(x64) == 0 {
		t.Fatalf("EmitAMD64 failed: len=%d err=%v", len(x64), err)
	}
	if err := exprjit.VerifyAMD64Code(x64); err != nil {
		t.Fatalf("VerifyAMD64Code rejected OpStrViewHashProbe: %v", err)
	}

	var arena exprjit.StringArena
	raws := []string{
		"", "hit", "miss", "123456789012", "1234567890123",
		"550e8400-e29b-41d4-a716-446655440000",
		"550e8400-e29b-41d4-a716-446655440001",
		"null_row_ignored",
	}
	views := make([]exprjit.StringView16, len(raws))
	for i, s := range raws {
		views[i] = arena.Append([]byte(s))
	}
	tbl := exprjit.BuildStrProbeTable([][]byte{
		[]byte(""),
		[]byte("hit"),
		[]byte("123456789012"),
		[]byte("550e8400-e29b-41d4-a716-446655440000"),
	})
	nulls := []uint64{1 << 7}
	gotIdx := make([]uint32, len(raws))
	wantIdx := make([]uint32, len(raws))
	var inGot, inWant exprjit.EvalInput
	inGot.RowCount, inWant.RowCount = len(raws), len(raws)
	inGot.StrViewCols[0], inWant.StrViewCols[0] = views, views
	inGot.StrViewArenas[0], inWant.StrViewArenas[0] = arena.Bytes(), arena.Bytes()
	inGot.StrViewNulls[0], inWant.StrViewNulls[0] = nulls, nulls
	inGot.StrProbeTables[0], inWant.StrProbeTables[0] = tbl, tbl
	inGot.OutIndices, inWant.OutIndices = gotIdx, wantIdx

	jit, err := exprjit.NewInstantJITExecutor(nil)
	if err != nil {
		t.Fatalf("NewInstantJITExecutor: %v", err)
	}
	defer func() { _ = jit.Close() }()
	var resGot, resWant exprjit.EvalResult
	if err := jit.Eval(&prog, &inGot, &resGot); err != nil {
		t.Fatalf("jit.Eval: %v", err)
	}
	if err := exprjit.EvalInterpreted(&prog, &inWant, &resWant); err != nil {
		t.Fatalf("EvalInterpreted: %v", err)
	}
	if resGot.Count != resWant.Count || resGot.Count != 4 {
		t.Fatalf("count mismatch: got=%d want=%d (expected 4)", resGot.Count, resWant.Count)
	}
	for i := range int(resGot.Count) {
		if gotIdx[i] != wantIdx[i] {
			t.Fatalf("idx[%d] mismatch: got=%d want=%d", i, gotIdx[i], wantIdx[i])
		}
	}
}
