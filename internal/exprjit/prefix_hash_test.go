package exprjit

import (
	"errors"
	"math"
	"math/rand/v2"
	"testing"
)

func TestEncodePrefixBEAndHashMix64(t *testing.T) {
	cases := []struct {
		a, b string
		lt   bool
	}{
		{"", "a", true},
		{"a", "a", false},
		{"2024-01-", "2024-02-", true},
		{"2024-12-", "2025-01-", true},
		{"\x00\x00\x00\x00\x00\x00\x00\x00", "\xff\x00\x00\x00\x00\x00\x00\x00", true}, // MSB unsigned!
		{"\x7f\xff\xff\xff\xff\xff\xff\xff", "\x80\x00\x00\x00\x00\x00\x00\x00", true}, // signed-negative > signed-positive unsigned!
		{"USD", "EUR", false},
		{"EUR", "USD", true},
		{"abcdefg\x00", "abcdefg\x01", true},
		{"abcdefghXXX", "abcdefghYYY", false}, // only first 8 bytes encoded
	}
	for _, tc := range cases {
		pa := uint64(EncodePrefixBE(tc.a))
		pb := uint64(EncodePrefixBE(tc.b))
		if (pa < pb) != tc.lt {
			t.Errorf("EncodePrefixBE(%q)=%#016x EncodePrefixBE(%q)=%#016x: lt=%v want %v",
				tc.a, pa, tc.b, pb, pa < pb, tc.lt)
		}
	}
	// HashMix64 bijectivity/avalanche sanity on edge inputs.
	seen := make(map[uint64]bool, 64)
	for _, x := range []uint64{0, 1, 2, 3, 0x7fffffffffffffff, 0x8000000000000000, math.MaxUint64, math.MaxUint64 - 1} {
		h := HashMix64(x)
		if seen[h] {
			t.Fatalf("HashMix64 collision on edge input %#x -> %#x", x, h)
		}
		seen[h] = true
	}
}

func TestPrefixHashAndHashGroupDifferential50K(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261223, 887766))
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	prefixEdges := []int64{
		0, 1, -1,
		int64(0x0000000000000001),
		int64(0x7fffffffffffffff),
		math.MinInt64, // 0x8000000000000000 (largest MSB below 0x8000...0001 unsigned)
		math.MinInt64 + 1,
		EncodePrefixBE("2024-01-"),
		EncodePrefixBE("2024-02-"),
		EncodePrefixBE("USD"),
		EncodePrefixBE("EUR"),
		EncodePrefixBE("PENDING_"),
		EncodePrefixBE("ACTIVE__"),
		-2, // 0xfffffffffffffffe
	}

	makeNulls := func(rows int, rate int) []uint64 {
		if rate == 0 || rows == 0 {
			return nil
		}
		w := make([]uint64, (rows+63)>>6)
		for r := range rows {
			if rng.IntN(100) < rate {
				w[r>>6] |= uint64(1) << uint(r&63)
			}
		}
		return w
	}

	checks := 0
	assertHashEqual := func(t *testing.T, label string, hCap int, gotRes, wantRes EvalResult, gotK, wantK, gotS, wantS []int64, gotC, wantC []uint64) {
		t.Helper()
		if gotRes.Count != wantRes.Count || gotRes.HashOverflow != wantRes.HashOverflow {
			t.Fatalf("%s: result mismatch got=%+v want=%+v", label, gotRes, wantRes)
		}
		for s := range hCap {
			if gotC[s] != wantC[s] || gotK[s] != wantK[s] || gotS[s] != wantS[s] {
				t.Fatalf("%s: slot %d got=(k=%d c=%d s=%d) want=(k=%d c=%d s=%d)",
					label, s, gotK[s], gotC[s], gotS[s], wantK[s], wantC[s], wantS[s])
			}
		}
	}

	// Phase 1: OpPrefixEq, OpPrefixLt, OpHashMix64 across ALL backends (scalar, noNull, ARM64/AMD64/RV64 emu, fallback).
	// 300 programs * 100 checks = 30,000+ differential checks.
	const prefixTrials = 1000
	for trial := range prefixTrials {
		rowCount := []int{0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 63, 64, 65, 130}[trial%15]
		c0 := make([]int64, rowCount)
		c1 := make([]int64, rowCount)
		for r := range rowCount {
			if rng.IntN(3) == 0 {
				c0[r] = prefixEdges[rng.IntN(len(prefixEdges))]
			} else {
				c0[r] = int64(rng.Uint64())
			}
			if rng.IntN(3) == 0 {
				c1[r] = prefixEdges[rng.IntN(len(prefixEdges))]
			} else {
				c1[r] = int64(rng.Uint64())
			}
		}
		nullRate := 0
		if trial%3 != 0 {
			nullRate = 25
		}
		n0 := makeNulls(rowCount, nullRate)
		n1 := makeNulls(rowCount, nullRate)

		var p Program
		switch trial % 5 {
		case 0: // OpPrefixEq vs constant
			constV := prefixEdges[trial%len(prefixEdges)]
			p = Program{
				NumCols: 1, FilterNode: 2, ValueNode: -1, Sink: SinkCount,
				Nodes: []Node{
					{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
					{Op: OpConstI64, Imm: constV, A: -1, B: -1, C: -1},
					{Op: OpPrefixEq, A: 0, B: 1, C: -1},
				},
			}
		case 1: // OpPrefixLt vs constant (signed/unsigned edge cases)
			constV := prefixEdges[trial%len(prefixEdges)]
			p = Program{
				NumCols: 1, FilterNode: 2, ValueNode: -1, Sink: SinkCount,
				Nodes: []Node{
					{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
					{Op: OpConstI64, Imm: constV, A: -1, B: -1, C: -1},
					{Op: OpPrefixLt, A: 0, B: 1, C: -1},
				},
			}
		case 2: // OpPrefixLt col0 < col1 with FilterIndices
			p = Program{
				NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkFilterIndices,
				Nodes: []Node{
					{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
					{Op: OpColRef, Col: 1, A: -1, B: -1, C: -1},
					{Op: OpPrefixLt, A: 0, B: 1, C: -1},
				},
			}
		case 3: // OpHashMix64 sum
			p = Program{
				NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkSumI64,
				Nodes: []Node{
					{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
					{Op: OpHashMix64, A: 0, B: -1, C: -1},
				},
			}
		case 4: // Combined PrefixEq || PrefixLt guarding HashMix64(col1)
			p = Program{
				NumCols: 2, FilterNode: 5, ValueNode: 6, Sink: SinkSumI64,
				Nodes: []Node{
					{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
					{Op: OpColRef, Col: 1, A: -1, B: -1, C: -1},
					{Op: OpConstI64, Imm: math.MinInt64, A: -1, B: -1, C: -1},
					{Op: OpPrefixEq, A: 0, B: 1, C: -1},
					{Op: OpPrefixLt, A: 0, B: 2, C: -1},
					{Op: OpOr, A: 3, B: 4, C: -1},
					{Op: OpHashMix64, A: 1, B: -1, C: -1},
				},
			}
		}
		vp, err := VerifyIR(&p)
		if err != nil {
			t.Fatalf("trial %d VerifyIR: %v", trial, err)
		}
		makeIn := func() EvalInput {
			in := EvalInput{RowCount: rowCount, RowBase: 7}
			in.Cols[0] = c0
			in.ColNulls[0] = n0
			if p.NumCols > 1 {
				in.Cols[1] = c1
				in.ColNulls[1] = n1
			}
			if p.Sink == SinkFilterIndices && rowCount > 0 {
				in.OutIndices = make([]uint32, rowCount)
			}
			return in
		}
		wantIn := makeIn()
		var want EvalResult
		if err := EvalInterpreted(&p, &wantIn, &want); err != nil {
			t.Fatalf("trial %d interp: %v", trial, err)
		}

		// Live host (ARM64/AMD64/RV64)
		cp, err := cache.Compile(&p)
		if err != nil {
			t.Fatalf("trial %d Compile: %v", trial, err)
		}
		gotIn := makeIn()
		var got EvalResult
		if err := cp.Eval(&gotIn, &got); err != nil {
			cp.Release()
			t.Fatalf("trial %d Eval: %v", trial, err)
		}
		cp.Release()
		if got.Count != want.Count || got.Sum != want.Sum {
			t.Fatalf("trial %d host mismatch got=%+v want=%+v", trial, got, want)
		}
		checks++

		// ARM64 scalar + noNull emu
		aWords, _, err := vp.EmitARM64()
		if err != nil {
			t.Fatalf("trial %d EmitARM64: %v", trial, err)
		}
		aIn := makeIn()
		var aRes EvalResult
		aMem := newEmuMem(&p, &aIn, &aRes)
		if err := runARM64Emu(aWords, aMem); err != nil {
			t.Fatalf("trial %d ARM64 emu: %v", trial, err)
		}
		aMem.syncResult(&aRes)
		if aRes.Count != want.Count || aRes.Sum != want.Sum {
			t.Fatalf("trial %d ARM64 emu mismatch got=%+v want=%+v", trial, aRes, want)
		}
		checks++

		if nullRate == 0 {
			aNNWords, _, err := vp.EmitARM64NoNull()
			if err != nil {
				t.Fatalf("trial %d EmitARM64NoNull: %v", trial, err)
			}
			nnIn := makeIn()
			var nnRes EvalResult
			nnMem := newEmuMem(&p, &nnIn, &nnRes)
			if err := runARM64Emu(aNNWords, nnMem); err != nil {
				t.Fatalf("trial %d ARM64NoNull emu: %v", trial, err)
			}
			nnMem.syncResult(&nnRes)
			if nnRes.Count != want.Count || nnRes.Sum != want.Sum {
				t.Fatalf("trial %d ARM64NoNull emu mismatch got=%+v want=%+v", trial, nnRes, want)
			}
			checks++
		}

		// AMD64 scalar + noNull emu
		xCode, err := vp.EmitAMD64()
		if err != nil {
			t.Fatalf("trial %d EmitAMD64: %v", trial, err)
		}
		xIn := makeIn()
		var xRes EvalResult
		xMem := newEmuMem(&p, &xIn, &xRes)
		if err := runAMD64Emu(xCode, xMem); err != nil {
			t.Fatalf("trial %d AMD64 emu: %v", trial, err)
		}
		xMem.syncResult(&xRes)
		if xRes.Count != want.Count || xRes.Sum != want.Sum {
			t.Fatalf("trial %d AMD64 emu mismatch got=%+v want=%+v", trial, xRes, want)
		}
		checks++

		if nullRate == 0 {
			xNNCode, err := vp.EmitAMD64NoNull()
			if err != nil {
				t.Fatalf("trial %d EmitAMD64NoNull: %v", trial, err)
			}
			xnIn := makeIn()
			var xnRes EvalResult
			xnMem := newEmuMem(&p, &xnIn, &xnRes)
			if err := runAMD64Emu(xNNCode, xnMem); err != nil {
				t.Fatalf("trial %d AMD64NoNull emu: %v", trial, err)
			}
			xnMem.syncResult(&xnRes)
			if xnRes.Count != want.Count || xnRes.Sum != want.Sum {
				t.Fatalf("trial %d AMD64NoNull emu mismatch got=%+v want=%+v", trial, xnRes, want)
			}
			checks++
		}

		// RV64IM scalar + noNull emu
		rWords, _, err := vp.EmitRISCV64()
		if err != nil {
			t.Fatalf("trial %d EmitRISCV64: %v", trial, err)
		}
		rIn := makeIn()
		var rRes EvalResult
		rMem := newEmuMem(&p, &rIn, &rRes)
		if err := runRISCV64Emu(rWords, rMem); err != nil {
			t.Fatalf("trial %d RV64 emu: %v", trial, err)
		}
		rMem.syncResult(&rRes)
		if rRes.Count != want.Count || rRes.Sum != want.Sum {
			t.Fatalf("trial %d RV64 emu mismatch got=%+v want=%+v", trial, rRes, want)
		}
		checks++

		if nullRate == 0 {
			if rNNWords, _, rerr := vp.EmitRISCV64NoNull(); rerr == nil {
				rnIn := makeIn()
				var rnRes EvalResult
				rnMem := newEmuMem(&p, &rnIn, &rnRes)
				if err := runRISCV64Emu(rNNWords, rnMem); err != nil {
					t.Fatalf("trial %d RV64NoNull emu: %v", trial, err)
				}
				rnMem.syncResult(&rnRes)
				if rnRes.Count != want.Count || rnRes.Sum != want.Sum {
					t.Fatalf("trial %d RV64NoNull emu mismatch got=%+v want=%+v", trial, rnRes, want)
				}
				checks++
			}
		}

		// Fast pure-Go fallback check (runs 4x-unrolled path for NOT-NULL SinkCount/SinkSumI64).
		fbIn := makeIn()
		var fbRes EvalResult
		if !p.evalFallbackFastNoNull(&fbIn, &fbRes) {
			if err := EvalInterpreted(&p, &fbIn, &fbRes); err != nil {
				t.Fatalf("trial %d fallback interp: %v", trial, err)
			}
		}
		if fbRes.Count != want.Count || fbRes.Sum != want.Sum {
			t.Fatalf("trial %d fallback mismatch got=%+v want=%+v", trial, fbRes, want)
		}
		checks++
	}

	// Phase 2: SinkHashGroupSum differential across ALL 4 backends (incl. live host,
	// full-table overflow, collisions, 0/-1/MinInt64/MaxInt64 keys, NULLs, filters).
	const hashTrials = 12000
	specialKeys := []int64{0, -1, 1, math.MinInt64, math.MaxInt64, 42, 43, -42}
	for trial := range hashTrials {
		hCap := []int{1, 2, 4, 8, 16, 32, 64}[trial%7]
		rowCount := []int{0, 1, 2, 3, 5, 8, 17, 33, 65}[trial%9]
		keys := make([]int64, rowCount)
		vals := make([]int64, rowCount)
		for r := range rowCount {
			switch trial % 4 {
			case 0: // dense special keys including 0, -1, MinInt64, MaxInt64
				keys[r] = specialKeys[rng.IntN(len(specialKeys))]
			case 1: // arbitrary high-entropy int64 keys
				keys[r] = int64(rng.Uint64())
			case 2: // force heavy wraparound & overflow (more distinct keys than hCap)
				keys[r] = int64(r) + int64(trial)*1000
			case 3: // repeated + edge keys
				keys[r] = specialKeys[r%len(specialKeys)]
			}
			vals[r] = int64(rng.IntN(2001) - 1000)
		}
		nullRate := 0
		if trial%2 == 1 {
			nullRate = 20
		}
		n0 := makeNulls(rowCount, nullRate)
		n1 := makeNulls(rowCount, nullRate)

		var p Program
		switch trial % 4 {
		case 0: // unfiltered direct column SUM (hits ARM64 hoisted fast path when non-null!)
			p = Program{
				NumCols: 2, FilterNode: -1, ValueNode: 0, GroupCol: 0, Sink: SinkHashGroupSum,
				Nodes: []Node{{Op: OpColRef, Col: 1, A: -1, B: -1, C: -1}},
			}
		case 1: // filtered by OpPrefixLt + computed value
			p = Program{
				NumCols: 2, FilterNode: 3, ValueNode: 4, GroupCol: 0, Sink: SinkHashGroupSum,
				Nodes: []Node{
					{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
					{Op: OpColRef, Col: 1, A: -1, B: -1, C: -1},
					{Op: OpConstI64, Imm: math.MinInt64, A: -1, B: -1, C: -1},
					{Op: OpPrefixLt, A: 0, B: 2, C: -1},
					{Op: OpAdd, A: 1, B: 1, C: -1},
				},
			}
		case 2: // OpHashMix64 value + OpAnd/OpOr 3VL filter
			p = Program{
				NumCols: 2, FilterNode: 5, ValueNode: 6, GroupCol: 0, Sink: SinkHashGroupSum,
				Nodes: []Node{
					{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
					{Op: OpColRef, Col: 1, A: -1, B: -1, C: -1},
					{Op: OpConstI64, Imm: 0, A: -1, B: -1, C: -1},
					{Op: OpGt, A: 1, B: 2, C: -1},
					{Op: OpIsNull, A: 0, B: -1, C: -1},
					{Op: OpOr, A: 3, B: 4, C: -1},
					{Op: OpHashMix64, A: 1, B: -1, C: -1},
				},
			}
		case 3: // direct unfiltered with OpConstI64 value=1 (COUNT per group via SUM)
			p = Program{
				NumCols: 2, FilterNode: -1, ValueNode: 0, GroupCol: 0, Sink: SinkHashGroupSum,
				Nodes: []Node{{Op: OpConstI64, Imm: 1, A: -1, B: -1, C: -1}},
			}
		}
		vp, err := VerifyIR(&p)
		if err != nil {
			t.Fatalf("hash trial %d VerifyIR: %v", trial, err)
		}
		makeIn := func() (EvalInput, []int64, []int64, []uint64) {
			hk := make([]int64, hCap)
			hs := make([]int64, hCap)
			hc := make([]uint64, hCap)
			in := EvalInput{
				RowCount: rowCount, HashKeys: hk, HashSums: hs, HashCounts: hc,
			}
			in.Cols[0] = keys
			in.Cols[1] = vals
			in.ColNulls[0] = n0
			in.ColNulls[1] = n1
			return in, hk, hs, hc
		}
		wantIn, wantK, wantS, wantC := makeIn()
		var want EvalResult
		if err := EvalInterpreted(&p, &wantIn, &want); err != nil {
			t.Fatalf("hash trial %d interp: %v", trial, err)
		}

		// Live host native execution (runs both general and fast noNull path on ARM64!)
		if trial < 400 {
			cp, err := cache.Compile(&p)
			if err != nil {
				t.Fatalf("hash trial %d Compile: %v", trial, err)
			}
			if NativeJITSupported() && !cp.IsNative() {
				t.Fatalf("hash trial %d expected native=true, got interpreter fallback", trial)
			}
			gotIn, gotK, gotS, gotC := makeIn()
			var got EvalResult
			if err := cp.Eval(&gotIn, &got); err != nil {
				cp.Release()
				t.Fatalf("hash trial %d Eval: %v", trial, err)
			}
			cp.Release()
			assertHashEqual(t, "host", hCap, got, want, gotK, wantK, gotS, wantS, gotC, wantC)
			checks++
		}

		// ARM64 general emu
		aWords, _, _, err := vp.EmitARM64Hash()
		if err != nil {
			t.Fatalf("hash trial %d EmitARM64Hash: %v", trial, err)
		}
		aIn, aK, aS, aC := makeIn()
		var aRes EvalResult
		aMem := newEmuMem(&p, &aIn, &aRes)
		if err := runARM64Emu(aWords, aMem); err != nil {
			t.Fatalf("hash trial %d ARM64 emu: %v", trial, err)
		}
		aMem.syncResult(&aRes)
		assertHashEqual(t, "arm64", hCap, aRes, want, aK, wantK, aS, wantS, aC, wantC)
		checks++

		// AMD64 hash emu
		xCode, err := vp.EmitAMD64Hash()
		if err != nil {
			t.Fatalf("hash trial %d EmitAMD64Hash: %v", trial, err)
		}
		xIn, xK, xS, xC := makeIn()
		var xRes EvalResult
		xMem := newEmuMem(&p, &xIn, &xRes)
		if err := runAMD64Emu(xCode, xMem); err != nil {
			t.Fatalf("hash trial %d AMD64 emu: %v", trial, err)
		}
		xMem.syncResult(&xRes)
		assertHashEqual(t, "amd64", hCap, xRes, want, xK, wantK, xS, wantS, xC, wantC)
		checks++

		// RV64IM hash emu
		rWords, _, err := vp.EmitRISCV64Hash()
		if err != nil {
			t.Fatalf("hash trial %d EmitRISCV64Hash: %v", trial, err)
		}
		rIn, rK, rS, rC := makeIn()
		var rRes EvalResult
		rMem := newEmuMem(&p, &rIn, &rRes)
		if err := runRISCV64Emu(rWords, rMem); err != nil {
			t.Fatalf("hash trial %d RV64 emu: %v", trial, err)
		}
		rMem.syncResult(&rRes)
		assertHashEqual(t, "rv64", hCap, rRes, want, rK, wantK, rS, wantS, rC, wantC)
		checks++

		// Fallback check (SinkHashGroupSum uses pure-Go interpreter path directly).
		fbIn, fbK, fbS, fbC := makeIn()
		var fbRes EvalResult
		if p.evalFallbackFastNoNull(&fbIn, &fbRes) {
			t.Fatalf("hash trial %d fallback fast unexpectedly accepted SinkHashGroupSum", trial)
		}
		if err := EvalInterpreted(&p, &fbIn, &fbRes); err != nil {
			t.Fatalf("hash trial %d fallback interp: %v", trial, err)
		}
		assertHashEqual(t, "fallback", hCap, fbRes, want, fbK, wantK, fbS, wantS, fbC, wantC)
		checks++
	}

	// Explicit fail-closed HashOverflow verification on host native!
	{
		p := Program{
			NumCols: 2, FilterNode: -1, ValueNode: 0, GroupCol: 0, Sink: SinkHashGroupSum,
			Nodes: []Node{{Op: OpColRef, Col: 1, A: -1, B: -1, C: -1}},
		}
		cp, err := cache.Compile(&p)
		if err != nil {
			t.Fatalf("overflow compile: %v", err)
		}
		defer cp.Release()
		in := EvalInput{
			RowCount:   5,
			HashKeys:   make([]int64, 4),
			HashSums:   make([]int64, 4),
			HashCounts: make([]uint64, 4),
		}
		in.Cols[0] = []int64{10, 20, 30, 40, 50}
		in.Cols[1] = []int64{1, 2, 3, 4, 5}
		var res EvalResult
		if err := cp.Eval(&in, &res); err != nil {
			t.Fatalf("overflow eval: %v", err)
		}
		if !res.HashOverflow || res.Count != 4 {
			t.Fatalf("expected HashOverflow=true Count=4, got %+v", res)
		}
		checks++
	}

	if checks < 50000 {
		t.Fatalf("expected >= 50,000 differential checks, ran %d", checks)
	}
	t.Logf("PASS: %d prefix/hash/hash-group differential checks (ARM64 live+emu, AMD64 emu, RV64IM emu, fallback)", checks)
}

func TestHashVerifierNegatives(t *testing.T) {
	// ARM64: reject unguarded backward branch, forbidden X19 write, untrusted base deref.
	if err := VerifyARM64HashCode([]uint32{0x17FFFFFF, a64RET}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected ARM64 unguarded back-branch reject, got %v", err)
	}
	if err := VerifyARM64HashCode([]uint32{0xD2800013, a64RET}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected ARM64 X19 write reject, got %v", err)
	}
	// Load scalar offHashCap into X9 and try to dereference it as a pointer!
	var a a64Asm
	a.ldrOff(9, a64Args, offHashCap)
	a.ldrIdx8(3, 9, 1)
	a.emit(a64RET)
	if err := VerifyARM64HashCode(a.words); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected ARM64 offHashCap-as-pointer reject, got %v", err)
	}

	// AMD64: reject unguarded back-branch, RBX write, offHashCap-as-pointer.
	var x x64Asm
	x.loadDisp32(x64R9, x64RDI, offHashCap)
	x.loadIdx8(x64RAX, x64R9, x64RSI)
	x.emit(0xC3)
	if err := VerifyAMD64HashCode(x.b); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected AMD64 offHashCap-as-pointer reject, got %v", err)
	}
	if err := VerifyAMD64HashCode([]byte{0x48, 0x89, 0xC3, 0xC3}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected AMD64 RBX write reject, got %v", err)
	}
	// Unguarded backward Jcc (JL -6)
	if err := VerifyAMD64HashCode([]byte{0x0F, 0x8C, 0xFA, 0xFF, 0xFF, 0xFF, 0xC3}); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected AMD64 unguarded JL reject, got %v", err)
	}

	// RV64IM: reject X27 (Go g), unguarded BLTU, offHashCap-as-pointer.
	var rv rvAsm
	rv.addi(27, rvZero, 1)
	rv.emit(rvRET)
	if err := VerifyRISCV64HashCode(rv.w); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected RV64 X27 write reject, got %v", err)
	}
	rv = rvAsm{}
	rv.ld(rvA6, rvA0, offHashCap)
	rv.ld(rvT0, rvA6, 0)
	rv.emit(rvRET)
	if err := VerifyRISCV64HashCode(rv.w); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected RV64 offHashCap-as-pointer reject, got %v", err)
	}
	rv = rvAsm{}
	bltu := rv.bltu(rvT0, rvA7)
	rv.patchB(bltu, 0)
	rv.emit(rvRET)
	if err := VerifyRISCV64HashCode(rv.w); !errors.Is(err, ErrVerifyRejected) {
		t.Fatalf("expected RV64 unguarded BLTU reject, got %v", err)
	}
}

func TestPrefixHashAndHashGroupZeroAllocs(t *testing.T) {
	if !NativeJITSupported() {
		t.Skip("native JIT disabled")
	}
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	const n = 4096
	col0 := make([]int64, n)
	col1 := make([]int64, n)
	for i := range n {
		col0[i] = int64(i % 256)
		col1[i] = int64(i)
	}

	pPrefix := &Program{
		NumCols: 1, FilterNode: 2, ValueNode: -1, Sink: SinkCount,
		Nodes: []Node{
			{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: OpConstI64, Imm: 128, A: -1, B: -1, C: -1},
			{Op: OpPrefixLt, A: 0, B: 1, C: -1},
		},
	}
	cpPrefix, err := cache.Compile(pPrefix)
	if err != nil || !cpPrefix.IsNative() {
		t.Fatalf("compile prefix: native=%v err=%v", cpPrefix != nil && cpPrefix.IsNative(), err)
	}
	defer cpPrefix.Release()
	inPrefix := EvalInput{RowCount: n}
	inPrefix.Cols[0] = col0
	var res EvalResult
	if a := testing.AllocsPerRun(20, func() {
		res = EvalResult{}
		if err := cpPrefix.Eval(&inPrefix, &res); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("OpPrefixLt allocs=%v want 0", a)
	}

	pMix := &Program{
		NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkSumI64,
		Nodes: []Node{
			{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: OpHashMix64, A: 0, B: -1, C: -1},
		},
	}
	cpMix, err := cache.Compile(pMix)
	if err != nil || !cpMix.IsNative() {
		t.Fatalf("compile hashmix: native=%v err=%v", cpMix != nil && cpMix.IsNative(), err)
	}
	defer cpMix.Release()
	if a := testing.AllocsPerRun(20, func() {
		res = EvalResult{}
		if err := cpMix.Eval(&inPrefix, &res); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("OpHashMix64 allocs=%v want 0", a)
	}

	pHash := &Program{
		NumCols: 2, FilterNode: -1, ValueNode: 0, GroupCol: 0, Sink: SinkHashGroupSum,
		Nodes: []Node{{Op: OpColRef, Col: 1, A: -1, B: -1, C: -1}},
	}
	cpHash, err := cache.Compile(pHash)
	if err != nil || !cpHash.IsNative() {
		t.Fatalf("compile hashgroup: native=%v err=%v", cpHash != nil && cpHash.IsNative(), err)
	}
	defer cpHash.Release()
	hk := make([]int64, 512)
	hs := make([]int64, 512)
	hc := make([]uint64, 512)
	inHash := EvalInput{RowCount: n, HashKeys: hk, HashSums: hs, HashCounts: hc}
	inHash.Cols[0] = col0
	inHash.Cols[1] = col1
	if a := testing.AllocsPerRun(20, func() {
		clear(hc)
		res = EvalResult{}
		if err := cpHash.Eval(&inHash, &res); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("SinkHashGroupSum allocs=%v want 0", a)
	}
}

func BenchmarkPrefixAndHashGroup1M(b *testing.B) {
	const n = 1 << 20 // 1,048,576 rows
	rng := rand.New(rand.NewPCG(42, 99))
	keys := make([]int64, n)
	vals := make([]int64, n)
	prefixes := make([]int64, n)
	tokens := []int64{
		EncodePrefixBE("ACTIVE__"),
		EncodePrefixBE("PENDING_"),
		EncodePrefixBE("CLOSED__"),
		EncodePrefixBE("FAILED__"),
		EncodePrefixBE("RETRY___"),
	}
	for i := range n {
		keys[i] = int64(rng.IntN(100_000)) // 100k distinct groups (> MaxGroups=65536!)
		vals[i] = int64(i & 255)
		prefixes[i] = tokens[rng.IntN(len(tokens))]
	}
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	// 1. OpPrefixEq 1M rows
	pPrefEq := &Program{
		NumCols: 1, FilterNode: 2, ValueNode: -1, Sink: SinkCount,
		Nodes: []Node{
			{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: OpConstI64, Imm: tokens[0], A: -1, B: -1, C: -1},
			{Op: OpPrefixEq, A: 0, B: 1, C: -1},
		},
	}
	cpPrefEq, err := cache.Compile(pPrefEq)
	if err != nil {
		b.Fatal(err)
	}
	defer cpPrefEq.Release()
	inPref := EvalInput{RowCount: n}
	inPref.Cols[0] = prefixes
	b.Run("prefix_eq_interp_1M", func(b *testing.B) {
		var res EvalResult
		b.ResetTimer()
		for range b.N {
			res = EvalResult{}
			_ = EvalInterpreted(pPrefEq, &inPref, &res)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("prefix_eq_native_1M", func(b *testing.B) {
		var res EvalResult
		b.ResetTimer()
		for range b.N {
			res = EvalResult{}
			_ = cpPrefEq.Eval(&inPref, &res)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})

	// 2. OpHashMix64 1M rows
	pMix := &Program{
		NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkSumI64,
		Nodes: []Node{
			{Op: OpColRef, Col: 0, A: -1, B: -1, C: -1},
			{Op: OpHashMix64, A: 0, B: -1, C: -1},
		},
	}
	cpMix, err := cache.Compile(pMix)
	if err != nil {
		b.Fatal(err)
	}
	defer cpMix.Release()
	inMix := EvalInput{RowCount: n}
	inMix.Cols[0] = keys
	b.Run("hashmix64_interp_1M", func(b *testing.B) {
		var res EvalResult
		b.ResetTimer()
		for range b.N {
			res = EvalResult{}
			_ = EvalInterpreted(pMix, &inMix, &res)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("hashmix64_native_1M", func(b *testing.B) {
		var res EvalResult
		b.ResetTimer()
		for range b.N {
			res = EvalResult{}
			_ = cpMix.Eval(&inMix, &res)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})

	// 3. High-cardinality SinkHashGroupSum (100k groups, 262,144-slot table) vs Go map & interp
	const hCap = 1 << 18 // 262,144 slots (~38% load)
	hk := make([]int64, hCap)
	hs := make([]int64, hCap)
	hc := make([]uint64, hCap)
	pHash := &Program{
		NumCols: 2, FilterNode: -1, ValueNode: 0, GroupCol: 0, Sink: SinkHashGroupSum,
		Nodes: []Node{{Op: OpColRef, Col: 1, A: -1, B: -1, C: -1}},
	}
	cpHash, err := cache.Compile(pHash)
	if err != nil {
		b.Fatal(err)
	}
	defer cpHash.Release()
	inHash := EvalInput{RowCount: n, HashKeys: hk, HashSums: hs, HashCounts: hc}
	inHash.Cols[0] = keys
	inHash.Cols[1] = vals

	b.Run("hashgroup_100k_gomap_1M", func(b *testing.B) {
		m := make(map[int64]int64, 100_000)
		b.ResetTimer()
		for range b.N {
			clear(m)
			for i := range n {
				m[keys[i]] += vals[i]
			}
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("hashgroup_100k_interp_1M", func(b *testing.B) {
		var res EvalResult
		b.ResetTimer()
		for range b.N {
			clear(hc)
			res = EvalResult{}
			_ = EvalInterpreted(pHash, &inHash, &res)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
	b.Run("hashgroup_100k_native_1M", func(b *testing.B) {
		var res EvalResult
		b.ResetTimer()
		for range b.N {
			clear(hc)
			res = EvalResult{}
			_ = cpHash.Eval(&inHash, &res)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
	})
}
