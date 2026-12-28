package exprjit

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func runRISCV64Emu(words []uint32, m *emuMem) error {
	var regs [32]uint64
	var fregs [32]uint64
	regs[rvA0] = emuArgsBase
	pc := 0
	steps := 0
	const maxSteps = 2_000_000

	checkWrite := func(rd uint32) error {
		if rd != rvZero && !rvAllowedWriteReg(rd) {
			return fmt.Errorf("sandbox trap: write to forbidden reg X%d at pc=%d", rd, pc)
		}
		return nil
	}

	for {
		if steps++; steps > maxSteps {
			return fmt.Errorf("rv64 emulator step cap exceeded")
		}
		if pc < 0 || pc >= len(words) {
			return fmt.Errorf("rv64 pc out of bounds: %d", pc)
		}
		w := words[pc]
		if w == rvRET {
			return nil
		}
		opcode := w & 0x7F
		rd := (w >> 7) & 0x1F
		funct3 := (w >> 12) & 0x7
		rs1 := (w >> 15) & 0x1F
		rs2 := (w >> 20) & 0x1F
		funct7 := (w >> 25) & 0x7F
		regs[0] = 0

		switch opcode {
		case rvOpLUI:
			if err := checkWrite(rd); err != nil {
				return err
			}
			regs[rd] = uint64(int64(int32(w & 0xFFFFF000)))
		case rvOpImm:
			if err := checkWrite(rd); err != nil {
				return err
			}
			imm := int64(int32(w) >> 20)
			switch funct3 {
			case 0:
				regs[rd] = uint64(int64(regs[rs1]) + imm)
			case 3:
				if regs[rs1] < uint64(imm) {
					regs[rd] = 1
				} else {
					regs[rd] = 0
				}
			case 4:
				regs[rd] = regs[rs1] ^ uint64(imm)
			case 7:
				regs[rd] = regs[rs1] & uint64(imm)
			case 1:
				regs[rd] = regs[rs1] << uint((w>>20)&63)
			case 5:
				if (w>>26)&0x3F == 0x10 {
					regs[rd] = uint64(int64(regs[rs1]) >> uint((w>>20)&63))
				} else {
					regs[rd] = regs[rs1] >> uint((w>>20)&63)
				}
			default:
				return fmt.Errorf("unsupported OP-IMM funct3=%d", funct3)
			}
		case rvOpImmW:
			if err := checkWrite(rd); err != nil {
				return err
			}
			imm := int32(w) >> 20
			regs[rd] = uint64(int64(int32(regs[rs1]) + imm))
		case rvOpReg:
			if err := checkWrite(rd); err != nil {
				return err
			}
			a, b := regs[rs1], regs[rs2]
			switch {
			case funct7 == 0x00 && funct3 == 0:
				regs[rd] = a + b
			case funct7 == 0x20 && funct3 == 0:
				regs[rd] = a - b
			case funct7 == 0x01 && funct3 == 0:
				regs[rd] = uint64(int64(a) * int64(b))
			case funct7 == 0x01 && funct3 == 1:
				regs[rd] = uint64(mulHiSigned64(int64(a), int64(b)))
			case funct7 == 0x00 && funct3 == 1:
				regs[rd] = a << uint(b&63)
			case funct7 == 0x00 && funct3 == 2:
				if int64(a) < int64(b) {
					regs[rd] = 1
				} else {
					regs[rd] = 0
				}
			case funct7 == 0x00 && funct3 == 3:
				if a < b {
					regs[rd] = 1
				} else {
					regs[rd] = 0
				}
			case funct7 == 0x00 && funct3 == 4:
				regs[rd] = a ^ b
			case funct7 == 0x00 && funct3 == 5:
				regs[rd] = a >> uint(b&63)
			case funct7 == 0x20 && funct3 == 5:
				regs[rd] = uint64(int64(a) >> uint(b&63))
			case funct7 == 0x00 && funct3 == 6:
				regs[rd] = a | b
			case funct7 == 0x00 && funct3 == 7:
				regs[rd] = a & b
			default:
				return fmt.Errorf("unsupported OP funct7=%#x funct3=%d", funct7, funct3)
			}
		case rvOpLoad:
			if err := checkWrite(rd); err != nil {
				return err
			}
			imm := int64(int32(w) >> 20)
			v, err := m.readU64(uint64(int64(regs[rs1]) + imm))
			if err != nil {
				return err
			}
			regs[rd] = v
		case rvOpStore:
			imm := int32(((w>>25)&0x7F)<<5 | ((w >> 7) & 0x1F))
			if imm >= 2048 {
				imm -= 4096
			}
			addr := uint64(int64(regs[rs1]) + int64(imm))
			if funct3 == 2 {
				if err := m.writeU32(addr, uint32(regs[rs2])); err != nil {
					return err
				}
			} else {
				if err := m.writeU64(addr, regs[rs2]); err != nil {
					return err
				}
			}
		case rvOpBranch:
			imm := int32(((w>>31)&1)<<12 | ((w>>7)&1)<<11 | ((w>>25)&0x3F)<<5 | ((w>>8)&0xF)<<1)
			if imm&0x1000 != 0 {
				imm |= ^int32(0x1FFF)
			}
			a, b := regs[rs1], regs[rs2]
			var take bool
			switch funct3 {
			case 0:
				take = a == b
			case 1:
				take = a != b
			case 4:
				take = int64(a) < int64(b)
			case 5:
				take = int64(a) >= int64(b)
			case 6:
				take = a < b
			case 7:
				take = a >= b
			default:
				return fmt.Errorf("unsupported branch funct3=%d", funct3)
			}
			if take {
				pc += int(imm) / 4
				continue
			}
		case rvOpFP:
			checkFP := func(f uint32) error {
				if f > 7 {
					return fmt.Errorf("sandbox trap: RV64D touched forbidden F%d at pc=%d", f, pc)
				}
				return nil
			}
			switch funct7 {
			case 0x01, 0x05, 0x09, 0x0D:
				if err := checkFP(rd | rs1 | rs2); err != nil {
					return err
				}
				fa, fb := math.Float64frombits(fregs[rs1]), math.Float64frombits(fregs[rs2])
				switch funct7 {
				case 0x01:
					fregs[rd] = math.Float64bits(fa + fb)
				case 0x05:
					fregs[rd] = math.Float64bits(fa - fb)
				case 0x09:
					fregs[rd] = math.Float64bits(fa * fb)
				case 0x0D:
					fregs[rd] = math.Float64bits(fa / fb)
				}
			case 0x2D: // FSQRT.D
				if err := checkFP(rd | rs1); err != nil {
					return err
				}
				fregs[rd] = math.Float64bits(math.Sqrt(math.Float64frombits(fregs[rs1])))
			case 0x61: // FCVT.L.D RTZ
				if err := checkWrite(rd); err != nil {
					return err
				}
				if err := checkFP(rs1); err != nil {
					return err
				}
				regs[rd] = uint64(F64ToI64Trunc(math.Float64frombits(fregs[rs1])))
			case 0x51:
				if err := checkWrite(rd); err != nil {
					return err
				}
				if err := checkFP(rs1 | rs2); err != nil {
					return err
				}
				fa, fb := math.Float64frombits(fregs[rs1]), math.Float64frombits(fregs[rs2])
				ok := false
				switch funct3 {
				case 2:
					ok = fa == fb
				case 1:
					ok = fa < fb
				case 0:
					ok = fa <= fb
				default:
					return fmt.Errorf("unsupported RV64D cmp funct3=%d", funct3)
				}
				if ok {
					regs[rd] = 1
				} else {
					regs[rd] = 0
				}
			case 0x69:
				if err := checkFP(rd); err != nil {
					return err
				}
				fregs[rd] = math.Float64bits(float64(int64(regs[rs1])))
			case 0x79:
				if err := checkFP(rd); err != nil {
					return err
				}
				fregs[rd] = regs[rs1]
			case 0x71:
				if err := checkWrite(rd); err != nil {
					return err
				}
				if err := checkFP(rs1); err != nil {
					return err
				}
				regs[rd] = fregs[rs1]
			default:
				return fmt.Errorf("unsupported RV64D funct7=%#x", funct7)
			}
		default:
			return fmt.Errorf("unsupported RV64IM opcode %#x word=%#08x", opcode, w)
		}
		regs[0] = 0
		pc++
	}
}

func TestRISCV64EmulatorDifferentialFuzz10000(t *testing.T) {
	rng := rand.New(rand.NewPCG(6464, 1919))
	const maxRows = 1024
	var cols [MaxCols][]int64
	var nulls [MaxCols][]uint64
	edgeVals := []int64{0, 1, -1, 2, 7, 63, 64, -64, 100, -100, math.MinInt64, math.MaxInt64}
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

	rowSchedule := []int{0, 1, 2, 3, 4, 7, 63, 64, 65, 1024}
	idxA, idxB := make([]uint32, maxRows), make([]uint32, maxRows)
	gSumA, gCntA := make([]int64, 64), make([]uint64, 64)
	gSumB, gCntB := make([]int64, 64), make([]uint64, 64)
	gMinA, gMaxA := make([]int64, 64), make([]int64, 64)
	gMinB, gMaxB := make([]int64, 64), make([]int64, 64)

	for iter := range 10000 {
		p := genRandomProgram(rng)
		vp, err := VerifyIR(p)
		if err != nil {
			t.Fatalf("iter %d VerifyIR: %v", iter, err)
		}
		words, _, err := vp.EmitRISCV64()
		if err != nil {
			t.Fatalf("iter %d EmitRISCV64: %v", iter, err)
		}
		rows := rowSchedule[iter%len(rowSchedule)]
		inA := EvalInput{RowCount: rows, RowBase: iter & 255, Cols: cols, OutIndices: idxA, GroupSums: gSumA, GroupCounts: gCntA, GroupMins: gMinA, GroupMaxs: gMaxA}
		inB := EvalInput{RowCount: rows, RowBase: iter & 255, Cols: cols, OutIndices: idxB, GroupSums: gSumB, GroupCounts: gCntB, GroupMins: gMinB, GroupMaxs: gMaxB}
		for c := range p.NumCols {
			if rng.IntN(2) == 0 {
				inA.ColNulls[c] = nulls[c]
				inB.ColNulls[c] = nulls[c]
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
			t.Fatalf("iter %d interp: %v", iter, err)
		}
		mem := newEmuMem(p, &inB, &resB)
		if err := runRISCV64Emu(words, mem); err != nil {
			t.Fatalf("iter %d rv64 emu trap (rows=%d sink=%d): %v", iter, rows, p.Sink, err)
		}
		mem.syncResult(&resB)
		if resA != resB {
			t.Fatalf("iter %d rows=%d sink=%d mismatch interp=%+v emu=%+v", iter, rows, p.Sink, resA, resB)
		}
		if p.Sink == SinkFilterIndices && !slices.Equal(idxA[:resA.Count], idxB[:resB.Count]) {
			t.Fatalf("iter %d filter indices mismatch", iter)
		}
		if (p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount) &&
			(!slices.Equal(gSumA[:p.MaxGroups], gSumB[:p.MaxGroups]) || !slices.Equal(gCntA[:p.MaxGroups], gCntB[:p.MaxGroups])) {
			t.Fatalf("iter %d group sum/count mismatch", iter)
		}
		if p.Sink == SinkGroupMinMaxSumCount &&
			(!slices.Equal(gMinA[:p.MaxGroups], gMinB[:p.MaxGroups]) || !slices.Equal(gMaxA[:p.MaxGroups], gMaxB[:p.MaxGroups])) {
			t.Fatalf("iter %d group min/max mismatch", iter)
		}
	}
	t.Logf("10,000 RV64IM emulated executions passed 100%%")
}

func TestRISCV64VerifierNegativeSecurity(t *testing.T) {
	cases := []struct {
		name  string
		words []uint32
	}{
		{"empty", nil},
		{"missing_ret", []uint32{rvI(rvOpImm, 0, rvT0, rvZero, 1)}},
		{"ecall", []uint32{0x00000073, rvRET}},
		{"ebreak", []uint32{0x00100073, rvRET}},
		{"csrrw", []uint32{0x30001073, rvRET}},
		{"jal", []uint32{0x0000006F, rvRET}},
		{"indirect_jalr", []uint32{0x00028067, rvRET}},
		{"write_X27_g", []uint32{rvI(rvOpImm, 0, 27, rvZero, 1), rvRET}},
		{"write_X2_sp", []uint32{rvI(rvOpImm, 0, 2, rvZero, 1), rvRET}},
		{"write_X1_ra", []uint32{rvI(rvOpImm, 0, 1, rvZero, 1), rvRET}},
		{"write_X8_s0", []uint32{rvI(rvOpImm, 0, 8, rvZero, 1), rvRET}},
		{"write_X10_a0", []uint32{rvI(rvOpImm, 0, rvA0, rvZero, 1), rvRET}},
		{"unguarded_back_branch", []uint32{rvB(4, rvA1, rvA2, 0), rvRET}},
	}
	for _, tc := range cases {
		if err := VerifyRISCV64Code(tc.words); err == nil {
			t.Errorf("VerifyRISCV64Code(%s) unexpectedly accepted %x", tc.name, tc.words)
		}
	}
}

func TestRISCV64NoNullAllSinksAndTails(t *testing.T) {
	cols := [MaxCols][]int64{}
	cols[0] = []int64{math.MinInt64, -10, -1, 0, 1, 2, 3, 7, 15, 42, math.MaxInt64, 9, 11}
	cols[1] = []int64{0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3, 0}
	sinks := []struct {
		name string
		p    *Program
	}{
		{"count", &Program{NumCols: 1, Nodes: []Node{{Op: OpColRef, Col: 0}, {Op: OpConstI64, Imm: 0}, {Op: OpGe, A: 0, B: 1}}, FilterNode: 2, ValueNode: -1, Sink: SinkCount}},
		{"sum", &Program{NumCols: 1, Nodes: []Node{{Op: OpColRef, Col: 0}, {Op: OpConstI64, Imm: -1}, {Op: OpGt, A: 0, B: 1}}, FilterNode: 2, ValueNode: 0, Sink: SinkSumI64}},
		{"minmaxsumcnt", &Program{NumCols: 1, Nodes: []Node{{Op: OpColRef, Col: 0}}, FilterNode: -1, ValueNode: 0, Sink: SinkMinMaxSumCount}},
		{"filter_indices", &Program{NumCols: 1, Nodes: []Node{{Op: OpColRef, Col: 0}, {Op: OpConstI64, Imm: 0}, {Op: OpGt, A: 0, B: 1}}, FilterNode: 2, ValueNode: -1, Sink: SinkFilterIndices}},
		{"group_sum", &Program{NumCols: 2, Nodes: []Node{{Op: OpColRef, Col: 0}}, FilterNode: -1, ValueNode: 0, GroupCol: 1, MaxGroups: 4, Sink: SinkGroupCodeSum}},
		{"group_minmax", &Program{NumCols: 2, Nodes: []Node{{Op: OpColRef, Col: 0}}, FilterNode: -1, ValueNode: 0, GroupCol: 1, MaxGroups: 4, Sink: SinkGroupMinMaxSumCount}},
	}
	for _, sc := range sinks {
		vp, err := VerifyIR(sc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", sc.name, err)
		}
		words, _, err := vp.EmitRISCV64NoNull()
		if err != nil {
			t.Fatalf("%s EmitRISCV64NoNull: %v", sc.name, err)
		}
		for _, n := range []int{0, 1, 2, 3, 4, 5, 7, 8, 9, len(cols[0])} {
			inA := EvalInput{RowCount: n, RowBase: 5, Cols: cols, OutIndices: make([]uint32, n), GroupSums: make([]int64, 4), GroupCounts: make([]uint64, 4), GroupMins: make([]int64, 4), GroupMaxs: make([]int64, 4)}
			inB := EvalInput{RowCount: n, RowBase: 5, Cols: cols, OutIndices: make([]uint32, n), GroupSums: make([]int64, 4), GroupCounts: make([]uint64, 4), GroupMins: make([]int64, 4), GroupMaxs: make([]int64, 4)}
			var want, got EvalResult
			if err := EvalInterpreted(sc.p, &inA, &want); err != nil {
				t.Fatalf("%s n=%d interp: %v", sc.name, n, err)
			}
			mem := newEmuMem(sc.p, &inB, &got)
			if err := runRISCV64Emu(words, mem); err != nil {
				t.Fatalf("%s n=%d emu: %v", sc.name, n, err)
			}
			mem.syncResult(&got)
			if got != want {
				t.Fatalf("%s n=%d got=%+v want=%+v", sc.name, n, got, want)
			}
			if sc.p.Sink == SinkFilterIndices && !slices.Equal(inA.OutIndices[:want.Count], inB.OutIndices[:got.Count]) {
				t.Fatalf("%s n=%d OutIndices mismatch", sc.name, n)
			}
			if (sc.p.Sink == SinkGroupCodeSum || sc.p.Sink == SinkGroupMinMaxSumCount) &&
				(!slices.Equal(inA.GroupSums, inB.GroupSums) || !slices.Equal(inA.GroupCounts, inB.GroupCounts)) {
				t.Fatalf("%s n=%d GroupSums/Counts mismatch", sc.name, n)
			}
			if sc.p.Sink == SinkGroupMinMaxSumCount &&
				(!slices.Equal(inA.GroupMins, inB.GroupMins) || !slices.Equal(inA.GroupMaxs, inB.GroupMaxs)) {
				t.Fatalf("%s n=%d GroupMins/Maxs mismatch", sc.name, n)
			}
		}
	}
}
