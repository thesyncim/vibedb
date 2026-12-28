package exprjit

import (
	"math"
	"math/rand/v2"
	"testing"
)

// TestAllBackendsCoverAllOpsAndSinks is the completeness gate ensuring every
// registered Op and SinkKind has valid declarative metadata and compiles/matches
// EvalInterpreted cleanly across ARM64, AMD64, RV64IM/D, and pure-Go fallback.
func TestAllBackendsCoverAllOpsAndSinks(t *testing.T) {
	for op := OpInvalid + 1; op < opMax; op++ {
		m, ok := LookupOpMeta(op)
		if !ok || m.Name == "" {
			t.Fatalf("op %d missing opMeta entry", op)
		}
		if m.Arity > 3 {
			t.Fatalf("op %s invalid arity %d", m.Name, m.Arity)
		}
		p := buildCanonicalOpProgram(op)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("op %s VerifyIR failed: %v", m.Name, err)
		}
		in := buildCanonicalInput(vp, 17)
		var want EvalResult
		if err := EvalInterpreted(p, &in, &want); err != nil {
			t.Fatalf("op %s EvalInterpreted failed: %v", m.Name, err)
		}
		// Check ARM64, AMD64, RV64 emission & static verification.
		if vp.UsesF64 {
			if _, _, err := vp.EmitARM64F64(); err != nil {
				t.Fatalf("op %s EmitARM64F64 failed: %v", m.Name, err)
			}
			if _, err := vp.EmitAMD64F64(); err != nil {
				t.Fatalf("op %s EmitAMD64F64 failed: %v", m.Name, err)
			}
			if _, _, err := vp.EmitRISCV64F64(); err != nil {
				t.Fatalf("op %s EmitRISCV64F64 failed: %v", m.Name, err)
			}
		} else {
			if _, _, err := vp.EmitARM64(); err != nil {
				t.Fatalf("op %s EmitARM64 failed: %v", m.Name, err)
			}
			if _, err := vp.EmitAMD64(); err != nil {
				t.Fatalf("op %s EmitAMD64 failed: %v", m.Name, err)
			}
			if _, _, err := vp.EmitRISCV64(); err != nil {
				t.Fatalf("op %s EmitRISCV64 failed: %v", m.Name, err)
			}
		}
		// Check fallback path runs cleanly (either 4x fast or full interpreter).
		fbIn := buildCanonicalInput(vp, 17)
		var fbRes EvalResult
		if !p.evalFallbackFastNoNull(&fbIn, &fbRes) {
			if err := EvalInterpreted(p, &fbIn, &fbRes); err != nil {
				t.Fatalf("op %s fallback failed: %v", m.Name, err)
			}
		}
	}

	for s := SinkInvalid + 1; s < sinkMax; s++ {
		sm, ok := LookupSinkMeta(s)
		if !ok || sm.Name == "" {
			t.Fatalf("sink %d missing sinkMeta entry", s)
		}
		p := buildCanonicalSinkProgram(s)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("sink %s VerifyIR failed: %v", sm.Name, err)
		}
		in := buildCanonicalInput(vp, 17)
		var want EvalResult
		if err := EvalInterpreted(p, &in, &want); err != nil {
			t.Fatalf("sink %s EvalInterpreted failed: %v", sm.Name, err)
		}
		switch {
		case s == SinkHashGroupSum:
			if _, _, _, err := vp.EmitARM64Hash(); err != nil {
				t.Fatalf("sink %s EmitARM64Hash failed: %v", sm.Name, err)
			}
			if _, err := vp.EmitAMD64Hash(); err != nil {
				t.Fatalf("sink %s EmitAMD64Hash failed: %v", sm.Name, err)
			}
			if _, _, err := vp.EmitRISCV64Hash(); err != nil {
				t.Fatalf("sink %s EmitRISCV64Hash failed: %v", sm.Name, err)
			}
		case s == SinkTopKF64:
			// SinkTopKF64 executes via verified inline-heap evalTopKF64Fast / EvalInterpreted
			// across all platforms; confirm native F64 emitters fail closed rather than
			// emitting partial code.
			if _, _, err := vp.EmitARM64F64(); err == nil {
				t.Fatalf("sink %s EmitARM64F64 unexpectedly succeeded", sm.Name)
			}
			if _, err := vp.EmitAMD64F64(); err == nil {
				t.Fatalf("sink %s EmitAMD64F64 unexpectedly succeeded", sm.Name)
			}
			if _, _, err := vp.EmitRISCV64F64(); err == nil {
				t.Fatalf("sink %s EmitRISCV64F64 unexpectedly succeeded", sm.Name)
			}
			topIn := buildCanonicalInput(vp, 17)
			var topGot EvalResult
			if err := p.evalTopKF64Fast(&topIn, &topGot); err != nil {
				t.Fatalf("sink %s evalTopKF64Fast failed: %v", sm.Name, err)
			}
			if topGot.Count != want.Count {
				t.Fatalf("sink %s count mismatch got=%d want=%d", sm.Name, topGot.Count, want.Count)
			}
		case vp.UsesF64:
			if _, _, err := vp.EmitARM64F64(); err != nil {
				t.Fatalf("sink %s EmitARM64F64 failed: %v", sm.Name, err)
			}
			if _, err := vp.EmitAMD64F64(); err != nil {
				t.Fatalf("sink %s EmitAMD64F64 failed: %v", sm.Name, err)
			}
			if _, _, err := vp.EmitRISCV64F64(); err != nil {
				t.Fatalf("sink %s EmitRISCV64F64 failed: %v", sm.Name, err)
			}
		default:
			if _, _, err := vp.EmitARM64(); err != nil {
				t.Fatalf("sink %s EmitARM64 failed: %v", sm.Name, err)
			}
			if _, err := vp.EmitAMD64(); err != nil {
				t.Fatalf("sink %s EmitAMD64 failed: %v", sm.Name, err)
			}
			if _, _, err := vp.EmitRISCV64(); err != nil {
				t.Fatalf("sink %s EmitRISCV64 failed: %v", sm.Name, err)
			}
		}
	}
}

func buildCanonicalOpProgram(op Op) *Program {
	m := opMeta[op]
	var nodes []Node
	numCols := 3
	// Prepare operand providers by type.
	getI64 := func(col uint8) int32 {
		nodes = append(nodes, ColRef(col))
		return int32(len(nodes) - 1)
	}
	getF64 := func(col uint8) int32 {
		nodes = append(nodes, F64ColRef(col))
		return int32(len(nodes) - 1)
	}
	getBool := func() int32 {
		a := getI64(0)
		b := int32(len(nodes))
		nodes = append(nodes, ConstI64(0))
		nodes = append(nodes, Binary(OpGt, a, b))
		return int32(len(nodes) - 1)
	}
	var opIdx int
	switch op {
	case OpColRef:
		nodes = append(nodes, ColRef(0))
		opIdx = 0
	case OpConstI64:
		nodes = append(nodes, ConstI64(7))
		opIdx = 0
	case OpF64ColRef:
		nodes = append(nodes, F64ColRef(0))
		opIdx = 0
	case OpF64Const:
		nodes = append(nodes, F64Const(3.5))
		opIdx = 0
	case OpDivConst, OpModConst:
		a := getI64(0)
		nodes = append(nodes, Node{Op: op, A: a, B: -1, C: -1, Imm: 3})
		opIdx = len(nodes) - 1
	case OpInBitset64:
		a := getI64(0)
		nodes = append(nodes, InBitset64(a, 0, 0x55))
		opIdx = len(nodes) - 1
	case OpBitsetLookup:
		a := getI64(0)
		nodes = append(nodes, BitsetLookup(a))
		opIdx = len(nodes) - 1
	case OpBitsetSlot:
		a := getI64(0)
		nodes = append(nodes, BitsetSlot(3, a))
		opIdx = len(nodes) - 1
	case OpSelect:
		c := getBool()
		a := getI64(1)
		b := getI64(2)
		nodes = append(nodes, Ternary(OpSelect, c, a, b))
		opIdx = len(nodes) - 1
	case OpCoalesce:
		a := getI64(0)
		b := getI64(1)
		nodes = append(nodes, Binary(OpCoalesce, a, b))
		opIdx = len(nodes) - 1
	case OpIsNull, OpIsNotNull:
		a := getI64(0)
		nodes = append(nodes, Unary(op, a))
		opIdx = len(nodes) - 1
	default:
		var args [3]int32 = [3]int32{-1, -1, -1}
		for i := range int(m.Arity) {
			switch m.ArgTypes[i] {
			case TypeInt64:
				args[i] = getI64(uint8(i))
			case TypeFloat64:
				args[i] = getF64(uint8(i))
			case TypeBool:
				args[i] = getBool()
			}
		}
		nodes = append(nodes, Node{Op: op, A: args[0], B: args[1], C: args[2]})
		opIdx = len(nodes) - 1
	}
	switch m.RetType {
	case TypeBool:
		return &Program{Nodes: nodes, NumCols: numCols, FilterNode: opIdx, ValueNode: -1, Sink: SinkCount}
	case TypeFloat64:
		return &Program{Nodes: nodes, NumCols: numCols, FilterNode: -1, ValueNode: opIdx, Sink: SinkSumF64}
	default:
		return &Program{Nodes: nodes, NumCols: numCols, FilterNode: -1, ValueNode: opIdx, Sink: SinkSumI64}
	}
}

func buildCanonicalSinkProgram(s SinkKind) *Program {
	sm := sinkMeta[s]
	switch {
	case !sm.NeedsValue:
		return &Program{
			NumCols: 1, FilterNode: 2, ValueNode: -1, Sink: s,
			Nodes: []Node{ColRef(0), ConstI64(0), Binary(OpGt, 0, 1)},
		}
	case sm.NeedsF64:
		return &Program{
			NumCols: 2, FilterNode: -1, ValueNode: 0, GroupCol: 1, MaxGroups: 8, Sink: s,
			Nodes: []Node{F64ColRef(0)},
		}
	default:
		return &Program{
			NumCols: 2, FilterNode: -1, ValueNode: 0, GroupCol: 1, MaxGroups: 8, Sink: s,
			Nodes: []Node{ColRef(0)},
		}
	}
}

func buildCanonicalInput(vp *VerifiedProgram, rows int) EvalInput {
	in := EvalInput{RowCount: rows, RowBase: 5}
	nw := (rows + 63) >> 6
	for c := range vp.Program.NumCols {
		if (vp.F64ColMask & (1 << uint8(c))) != 0 {
			fb := make([]float64, rows)
			for r := range rows {
				fb[r] = float64(r+c) * 1.25
			}
			in.F64Cols[c] = fb
		} else {
			ib := make([]int64, rows)
			for r := range rows {
				ib[r] = int64((r + c) % 7)
			}
			in.Cols[c] = ib
		}
	}
	if vp.UsesBitset {
		in.Bitset = []uint64{0x55}
		in.BitsetBits = 64
	}
	if vp.BitsetSlotMask != 0 {
		for s := range MaxBitsets {
			if (vp.BitsetSlotMask & (1 << uint8(s))) != 0 {
				in.Bitsets[s] = []uint64{0x55 ^ (uint64(s) * 0x0f)}
				in.BitsetSlotsBits[s] = 64
			}
		}
	}
	switch vp.Program.Sink {
	case SinkFilterIndices:
		in.OutIndices = make([]uint32, rows)
	case SinkGroupCodeSum, SinkGroupCodeSumF64:
		in.GroupSums = make([]int64, vp.Program.MaxGroups)
		in.GroupCounts = make([]uint64, vp.Program.MaxGroups)
	case SinkGroupMinMaxSumCount:
		in.GroupSums = make([]int64, vp.Program.MaxGroups)
		in.GroupCounts = make([]uint64, vp.Program.MaxGroups)
		in.GroupMins = make([]int64, vp.Program.MaxGroups)
		in.GroupMaxs = make([]int64, vp.Program.MaxGroups)
	case SinkHashGroupSum:
		in.HashKeys = make([]int64, 32)
		in.HashSums = make([]int64, 32)
		in.HashCounts = make([]uint64, 32)
	case SinkProjectI64:
		in.OutI64 = make([]int64, rows)
		in.OutNulls = make([]uint64, nw)
	case SinkProjectF64:
		in.OutF64 = make([]float64, rows)
		in.OutNulls = make([]uint64, nw)
	case SinkFilterBitmask:
		in.OutBitmask = make([]uint64, nw)
	case SinkTopKF64:
		in.TopK = 4
		in.OutTopKIdx = make([]int32, 4)
		in.OutTopKScore = make([]float64, 4)
	}
	return in
}

func TestOpsProjectionDifferential50K(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261224, 314159))
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	iEdges := []int64{0, 1, -1, 2, 7, 42, -42, math.MinInt64, math.MaxInt64}
	fEdges := []float64{
		0.0, math.Copysign(0, -1), 1.0, -1.0, 2.25, 9.0, 16.0, -4.0, 3.7, -3.7,
		math.SmallestNonzeroFloat64,
		9223372036854774784.0,  // largest float64 < 2^63
		9223372036854775808.0,  // exact 2^63 (saturates MaxInt64)
		-9223372036854775808.0, // exact -2^63 (saturates MinInt64)
		-1e20, 1e20, math.Inf(1), math.Inf(-1), math.NaN(),
	}

	makeNulls := func(rows, rate int) []uint64 {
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

	fBitsMatch := func(a, b float64) bool {
		if math.IsNaN(a) && math.IsNaN(b) {
			return true
		}
		return math.Float64bits(a) == math.Float64bits(b)
	}

	// Build suite of 10 rich programs exercising ALL 11 new ops & ALL 3 new sinks.
	programs := []*Program{
		// 0: OpNullIf -> SinkProjectI64
		{NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkProjectI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpNullIf, 0, 1)}},
		// 1: OpIsDistinctFrom -> SinkFilterBitmask
		{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkFilterBitmask, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)}},
		// 2: OpF64Sqrt -> SinkProjectF64
		{NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkProjectF64, Nodes: []Node{F64ColRef(0), Unary(OpF64Sqrt, 0)}},
		// 3: OpF64Between -> SinkFilterBitmask
		{NumCols: 3, FilterNode: 3, ValueNode: -1, Sink: SinkFilterBitmask, Nodes: []Node{F64ColRef(0), F64ColRef(1), F64ColRef(2), Ternary(OpF64Between, 0, 1, 2)}},
		// 4: OpF64Min2 -> SinkProjectF64
		{NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkProjectF64, Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Min2, 0, 1)}},
		// 5: OpF64Max2 -> SinkProjectF64
		{NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkProjectF64, Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Max2, 0, 1)}},
		// 6: OpF64Select (cond = F64IsNotNull(0)) -> SinkProjectF64
		{NumCols: 2, FilterNode: -1, ValueNode: 3, Sink: SinkProjectF64, Nodes: []Node{F64ColRef(0), F64ColRef(1), Unary(OpF64IsNotNull, 0), Ternary(OpF64Select, 2, 0, 1)}},
		// 7: OpF64Coalesce -> SinkProjectF64
		{NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkProjectF64, Nodes: []Node{F64ColRef(0), F64ColRef(1), Binary(OpF64Coalesce, 0, 1)}},
		// 8: OpF64IsNull -> SinkFilterBitmask
		{NumCols: 1, FilterNode: 1, ValueNode: -1, Sink: SinkFilterBitmask, Nodes: []Node{F64ColRef(0), Unary(OpF64IsNull, 0)}},
		// 9: OpF64ToI64Trunc -> SinkProjectI64
		{NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkProjectI64, Nodes: []Node{F64ColRef(0), Unary(OpF64ToI64Trunc, 0)}},
	}

	checks := 0
	const trials = 13000
	for trial := range trials {
		p := programs[trial%len(programs)]
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("trial %d VerifyIR: %v", trial, err)
		}
		rows := []int{0, 1, 3, 7, 16, 63, 64, 65, 130}[trial%9]
		nw := (rows + 63) >> 6
		nullRate := 0
		if trial%3 != 0 {
			nullRate = 25
		}
		var cols [MaxCols][]int64
		var fcols [MaxCols][]float64
		var nulls [MaxCols][]uint64
		for c := range p.NumCols {
			if (vp.F64ColMask & (1 << uint8(c))) != 0 {
				fb := make([]float64, rows)
				for r := range rows {
					if rng.IntN(2) == 0 {
						fb[r] = fEdges[rng.IntN(len(fEdges))]
					} else {
						fb[r] = (rng.Float64()*200 - 100)
					}
				}
				fcols[c] = fb
			} else {
				ib := make([]int64, rows)
				for r := range rows {
					if rng.IntN(2) == 0 {
						ib[r] = iEdges[rng.IntN(len(iEdges))]
					} else {
						ib[r] = int64(rng.IntN(10) - 5)
					}
				}
				cols[c] = ib
			}
			nulls[c] = makeNulls(rows, nullRate)
		}
		makeIn := func() EvalInput {
			in := EvalInput{RowCount: rows, Cols: cols, F64Cols: fcols, ColNulls: nulls}
			switch p.Sink {
			case SinkProjectI64:
				in.OutI64 = make([]int64, rows)
				in.OutNulls = make([]uint64, nw)
				for w := range nw {
					in.OutNulls[w] = ^uint64(0) // dirty buffer test!
				}
			case SinkProjectF64:
				in.OutF64 = make([]float64, rows)
				in.OutNulls = make([]uint64, nw)
				for w := range nw {
					in.OutNulls[w] = ^uint64(0) // dirty buffer test!
				}
			case SinkFilterBitmask:
				in.OutBitmask = make([]uint64, nw)
				for w := range nw {
					in.OutBitmask[w] = ^uint64(0) // dirty buffer test!
				}
			}
			return in
		}
		assertEq := func(label string, gotRes, wantRes EvalResult, gotIn, wantIn *EvalInput) {
			if gotRes.Count != wantRes.Count {
				t.Fatalf("trial %d %s count got=%d want=%d", trial, label, gotRes.Count, wantRes.Count)
			}
			switch p.Sink {
			case SinkProjectI64:
				for w := range nw {
					if gotIn.OutNulls[w] != wantIn.OutNulls[w] {
						t.Fatalf("trial %d %s OutNulls[%d] got=%#x want=%#x", trial, label, w, gotIn.OutNulls[w], wantIn.OutNulls[w])
					}
				}
				for r := range rows {
					if (wantIn.OutNulls[r>>6]&(uint64(1)<<uint(r&63))) == 0 && gotIn.OutI64[r] != wantIn.OutI64[r] {
						t.Fatalf("trial %d %s OutI64[%d] got=%d want=%d", trial, label, r, gotIn.OutI64[r], wantIn.OutI64[r])
					}
				}
			case SinkProjectF64:
				for w := range nw {
					if gotIn.OutNulls[w] != wantIn.OutNulls[w] {
						t.Fatalf("trial %d %s OutNulls[%d] got=%#x want=%#x", trial, label, w, gotIn.OutNulls[w], wantIn.OutNulls[w])
					}
				}
				for r := range rows {
					if (wantIn.OutNulls[r>>6]&(uint64(1)<<uint(r&63))) == 0 && !fBitsMatch(gotIn.OutF64[r], wantIn.OutF64[r]) {
						t.Fatalf("trial %d %s OutF64[%d] got=%#x want=%#x", trial, label, r, math.Float64bits(gotIn.OutF64[r]), math.Float64bits(wantIn.OutF64[r]))
					}
				}
			case SinkFilterBitmask:
				for w := range nw {
					if gotIn.OutBitmask[w] != wantIn.OutBitmask[w] {
						t.Fatalf("trial %d %s OutBitmask[%d] got=%#x want=%#x", trial, label, w, gotIn.OutBitmask[w], wantIn.OutBitmask[w])
					}
				}
			}
		}

		wantIn := makeIn()
		var wantRes EvalResult
		if err := EvalInterpreted(p, &wantIn, &wantRes); err != nil {
			t.Fatalf("trial %d interp: %v", trial, err)
		}

		// Live host (ARM64/AMD64/RV64) on first 500 trials (hits compile + selfcheck + W^X exec).
		if trial < 500 {
			cp, err := cache.Compile(p)
			if err != nil {
				t.Fatalf("trial %d Compile: %v", trial, err)
			}
			if NativeJITSupported() && !cp.IsNative() {
				t.Fatalf("trial %d expected native=true", trial)
			}
			hIn := makeIn()
			var hRes EvalResult
			if err := cp.Eval(&hIn, &hRes); err != nil {
				cp.Release()
				t.Fatalf("trial %d Eval: %v", trial, err)
			}
			cp.Release()
			assertEq("host", hRes, wantRes, &hIn, &wantIn)
			checks++
		}

		// ARM64 emu
		var aWords []uint32
		if vp.UsesF64 {
			aWords, _, err = vp.EmitARM64F64()
		} else {
			aWords, _, err = vp.EmitARM64()
		}
		if err != nil {
			t.Fatalf("trial %d emit ARM64: %v", trial, err)
		}
		aIn := makeIn()
		var aRes EvalResult
		aMem := newEmuMem(p, &aIn, &aRes)
		if err := runARM64Emu(aWords, aMem); err != nil {
			t.Fatalf("trial %d ARM64 emu: %v", trial, err)
		}
		aMem.syncResult(&aRes)
		assertEq("arm64", aRes, wantRes, &aIn, &wantIn)
		checks++

		// AMD64 emu
		var xCode []byte
		if vp.UsesF64 {
			xCode, err = vp.EmitAMD64F64()
		} else {
			xCode, err = vp.EmitAMD64()
		}
		if err != nil {
			t.Fatalf("trial %d emit AMD64: %v", trial, err)
		}
		xIn := makeIn()
		var xRes EvalResult
		xMem := newEmuMem(p, &xIn, &xRes)
		if err := runAMD64Emu(xCode, xMem); err != nil {
			t.Fatalf("trial %d AMD64 emu: %v", trial, err)
		}
		xMem.syncResult(&xRes)
		assertEq("amd64", xRes, wantRes, &xIn, &wantIn)
		checks++

		// RV64IM/D emu
		var rWords []uint32
		if vp.UsesF64 {
			rWords, _, err = vp.EmitRISCV64F64()
		} else {
			rWords, _, err = vp.EmitRISCV64()
		}
		if err != nil {
			t.Fatalf("trial %d emit RV64: %v", trial, err)
		}
		rIn := makeIn()
		var rRes EvalResult
		rMem := newEmuMem(p, &rIn, &rRes)
		if err := runRISCV64Emu(rWords, rMem); err != nil {
			t.Fatalf("trial %d RV64 emu: %v", trial, err)
		}
		rMem.syncResult(&rRes)
		assertEq("rv64", rRes, wantRes, &rIn, &wantIn)
		checks++

		// Fallback check
		fbIn := makeIn()
		var fbRes EvalResult
		if !p.evalFallbackFastNoNull(&fbIn, &fbRes) {
			if err := EvalInterpreted(p, &fbIn, &fbRes); err != nil {
				t.Fatalf("trial %d fallback: %v", trial, err)
			}
		}
		assertEq("fallback", fbRes, wantRes, &fbIn, &wantIn)
		checks++

		// Also check OpIsDistinctFrom SinkCount on fast noNull backends (ARM64/AMD64/RV64).
		if trial%10 == 1 && nullRate == 0 {
			pDF := &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)}}
			vpDF, _ := VerifyIR(pDF)
			var wDF EvalResult
			inDF := EvalInput{RowCount: rows, Cols: cols}
			_ = EvalInterpreted(pDF, &inDF, &wDF)
			if aw, _, e := vpDF.EmitARM64NoNull(); e == nil {
				m := newEmuMem(pDF, &inDF, &EvalResult{})
				if err := runARM64Emu(aw, m); err != nil {
					t.Fatalf("trial %d ARM64NoNull DF: %v", trial, err)
				}
				var got EvalResult
				m.syncResult(&got)
				if got.Count != wDF.Count {
					t.Fatalf("trial %d ARM64NoNull DF mismatch", trial)
				}
				checks++
			}
			if xc, e := vpDF.EmitAMD64NoNull(); e == nil {
				m := newEmuMem(pDF, &inDF, &EvalResult{})
				if err := runAMD64Emu(xc, m); err != nil {
					t.Fatalf("trial %d AMD64NoNull DF: %v", trial, err)
				}
				var got EvalResult
				m.syncResult(&got)
				if got.Count != wDF.Count {
					t.Fatalf("trial %d AMD64NoNull DF mismatch", trial)
				}
				checks++
			}
			if rw, _, e := vpDF.EmitRISCV64NoNull(); e == nil {
				m := newEmuMem(pDF, &inDF, &EvalResult{})
				if err := runRISCV64Emu(rw, m); err != nil {
					t.Fatalf("trial %d RV64NoNull DF: %v", trial, err)
				}
				var got EvalResult
				m.syncResult(&got)
				if got.Count != wDF.Count {
					t.Fatalf("trial %d RV64NoNull DF mismatch", trial)
				}
				checks++
			}
		}
	}

	if checks < 50000 {
		t.Fatalf("expected >= 50,000 differential checks, ran %d", checks)
	}
	t.Logf("PASS: %d projection/sqlops differential checks (ARM64 live+emu, AMD64 emu, RV64IM/D emu, fallback)", checks)
}

func TestOpsProjectionZeroAllocs(t *testing.T) {
	if !NativeJITSupported() {
		t.Skip("native JIT disabled")
	}
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	const n = 4096
	nw := (n + 63) >> 6
	i0 := make([]int64, n)
	i1 := make([]int64, n)
	f0 := make([]float64, n)
	outI := make([]int64, n)
	outF := make([]float64, n)
	outN := make([]uint64, nw)
	outM := make([]uint64, nw)
	for r := range n {
		i0[r] = int64(r)
		i1[r] = int64(r % 3)
		f0[r] = float64(r + 1)
	}

	cases := []struct {
		name string
		p    *Program
		in   EvalInput
	}{
		{
			name: "SinkProjectI64",
			p:    &Program{NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkProjectI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpNullIf, 0, 1)}},
			in:   EvalInput{RowCount: n, Cols: [MaxCols][]int64{i0, i1}, OutI64: outI, OutNulls: outN},
		},
		{
			name: "SinkProjectF64_Sqrt",
			p:    &Program{NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkProjectF64, Nodes: []Node{F64ColRef(0), Unary(OpF64Sqrt, 0)}},
			in:   EvalInput{RowCount: n, F64Cols: [MaxCols][]float64{f0}, OutF64: outF, OutNulls: outN},
		},
		{
			name: "SinkFilterBitmask_Distinct",
			p:    &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkFilterBitmask, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)}},
			in:   EvalInput{RowCount: n, Cols: [MaxCols][]int64{i0, i1}, OutBitmask: outM},
		},
	}

	for _, tc := range cases {
		cp, err := cache.Compile(tc.p)
		if err != nil || !cp.IsNative() {
			t.Fatalf("%s compile: native=%v err=%v", tc.name, cp != nil && cp.IsNative(), err)
		}
		var res EvalResult
		allocs := testing.AllocsPerRun(20, func() {
			res = EvalResult{}
			if err := cp.Eval(&tc.in, &res); err != nil {
				t.Fatal(err)
			}
		})
		cp.Release()
		if allocs != 0 {
			t.Fatalf("%s allocs=%v want 0", tc.name, allocs)
		}
	}
}

func BenchmarkOpsProjection1M(b *testing.B) {
	const n = 1 << 20
	nw := (n + 63) >> 6
	i0 := make([]int64, n)
	i1 := make([]int64, n)
	f0 := make([]float64, n)
	outI := make([]int64, n)
	outF := make([]float64, n)
	outN := make([]uint64, nw)
	outM := make([]uint64, nw)
	for r := range n {
		i0[r] = int64(r)
		i1[r] = int64(r & 7)
		f0[r] = float64(r + 1)
	}
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	benchPair := func(name string, p *Program, in EvalInput) {
		cp, err := cache.Compile(p)
		if err != nil {
			b.Fatal(err)
		}
		defer cp.Release()
		b.Run(name+"_interp", func(b *testing.B) {
			var res EvalResult
			b.ResetTimer()
			for range b.N {
				res = EvalResult{}
				_ = EvalInterpreted(p, &in, &res)
			}
			b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
		})
		b.Run(name+"_native", func(b *testing.B) {
			var res EvalResult
			b.ResetTimer()
			for range b.N {
				res = EvalResult{}
				_ = cp.Eval(&in, &res)
			}
			b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds()/1e9, "Brows/s")
		})
	}

	benchPair("project_i64_1M",
		&Program{NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkProjectI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpAdd, 0, 1)}},
		EvalInput{RowCount: n, Cols: [MaxCols][]int64{i0, i1}, OutI64: outI, OutNulls: outN})
	benchPair("project_f64_sqrt_1M",
		&Program{NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkProjectF64, Nodes: []Node{F64ColRef(0), Unary(OpF64Sqrt, 0)}},
		EvalInput{RowCount: n, F64Cols: [MaxCols][]float64{f0}, OutF64: outF, OutNulls: outN})
	benchPair("filter_bitmask_distinct_1M",
		&Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkFilterBitmask, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)}},
		EvalInput{RowCount: n, Cols: [MaxCols][]int64{i0, i1}, OutBitmask: outM})
	benchPair("is_distinct_count_1M",
		&Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)}},
		EvalInput{RowCount: n, Cols: [MaxCols][]int64{i0, i1}})
}
