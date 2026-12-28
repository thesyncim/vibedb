package exprjit

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"testing"
)

// Pure-Go deterministic x86-64 subset CPU emulator used to verify EVERY byte
// emitted by EmitAMD64 and EmitAMD64NoNull on any host architecture (including
// darwin/arm64), enforcing register-sandbox and memory-bounds invariants.
const (
	emuArgsBase       uint64 = 0x1000_0000
	emuSpillBase      uint64 = 0x2000_0000
	emuOutBase        uint64 = 0x3000_0000
	emuGSumBase       uint64 = 0x4000_0000
	emuGCntBase       uint64 = 0x5000_0000
	emuGMinBase       uint64 = 0x5100_0000
	emuGMaxBase       uint64 = 0x5200_0000
	emuColsBase       uint64 = 0x6000_0000
	emuNullBase       uint64 = 0x7000_0000
	emuBitsetBase     uint64 = 0x7800_0000
	emuF64ColsBase    uint64 = 0x8000_0000
	emuHashKeysBase   uint64 = 0x9000_0000
	emuHashSumsBase   uint64 = 0x9100_0000
	emuHashCntsBase   uint64 = 0x9200_0000
	emuOutI64Base     uint64 = 0x9300_0000
	emuOutF64Base     uint64 = 0x9400_0000
	emuOutNullsBase   uint64 = 0x9500_0000
	emuOutBitmaskBase uint64 = 0x9600_0000
	emuStride         uint64 = 0x0010_0000 // 1 MiB per column slot
)

type emuMem struct {
	args  [batchArgsSize]byte
	spill [MaxOps]int64
	in    *EvalInput
	p     *Program
}

func (m *emuMem) readU64(addr uint64) (uint64, error) {
	switch {
	case addr >= emuArgsBase && addr+8 <= emuArgsBase+batchArgsSize:
		return binary.LittleEndian.Uint64(m.args[addr-emuArgsBase:]), nil
	case addr >= emuSpillBase && addr+8 <= emuSpillBase+MaxOps*8:
		return uint64(m.spill[(addr-emuSpillBase)/8]), nil
	case addr >= emuGSumBase && addr < emuGSumBase+uint64(len(m.in.GroupSums))*8:
		return uint64(m.in.GroupSums[(addr-emuGSumBase)/8]), nil
	case addr >= emuGCntBase && addr < emuGCntBase+uint64(len(m.in.GroupCounts))*8:
		return m.in.GroupCounts[(addr-emuGCntBase)/8], nil
	case addr >= emuGMinBase && addr < emuGMinBase+uint64(len(m.in.GroupMins))*8:
		return uint64(m.in.GroupMins[(addr-emuGMinBase)/8]), nil
	case addr >= emuGMaxBase && addr < emuGMaxBase+uint64(len(m.in.GroupMaxs))*8:
		return uint64(m.in.GroupMaxs[(addr-emuGMaxBase)/8]), nil
	case addr >= emuColsBase && addr < emuColsBase+MaxCols*emuStride:
		c := (addr - emuColsBase) / emuStride
		off := (addr - emuColsBase) % emuStride
		if int(c) >= m.p.NumCols || off%8 != 0 || int(off/8) >= len(m.in.Cols[c]) {
			return 0, fmt.Errorf("OOB col read c=%d off=%d", c, off)
		}
		return uint64(m.in.Cols[c][off/8]), nil
	case addr >= emuNullBase && addr < emuNullBase+MaxCols*emuStride:
		c := (addr - emuNullBase) / emuStride
		off := (addr - emuNullBase) % emuStride
		if int(c) >= m.p.NumCols || off%8 != 0 || int(off/8) >= len(m.in.ColNulls[c]) {
			return 0, fmt.Errorf("OOB null read c=%d off=%d", c, off)
		}
		return m.in.ColNulls[c][off/8], nil
	case addr >= emuBitsetBase && addr < emuBitsetBase+uint64(len(m.in.Bitset))*8:
		off := addr - emuBitsetBase
		if off%8 != 0 {
			return 0, fmt.Errorf("unaligned bitset read off=%d", off)
		}
		return m.in.Bitset[off/8], nil
	case addr >= emuF64ColsBase && addr < emuF64ColsBase+MaxCols*emuStride:
		c := (addr - emuF64ColsBase) / emuStride
		off := (addr - emuF64ColsBase) % emuStride
		if int(c) >= m.p.NumCols || off%8 != 0 || int(off/8) >= len(m.in.F64Cols[c]) {
			return 0, fmt.Errorf("OOB f64 col read c=%d off=%d", c, off)
		}
		return math.Float64bits(m.in.F64Cols[c][off/8]), nil
	case addr >= emuHashKeysBase && addr < emuHashKeysBase+uint64(len(m.in.HashKeys))*8:
		return uint64(m.in.HashKeys[(addr-emuHashKeysBase)/8]), nil
	case addr >= emuHashSumsBase && addr < emuHashSumsBase+uint64(len(m.in.HashSums))*8:
		return uint64(m.in.HashSums[(addr-emuHashSumsBase)/8]), nil
	case addr >= emuHashCntsBase && addr < emuHashCntsBase+uint64(len(m.in.HashCounts))*8:
		return m.in.HashCounts[(addr-emuHashCntsBase)/8], nil
	case addr >= emuOutI64Base && addr < emuOutI64Base+uint64(len(m.in.OutI64))*8:
		return uint64(m.in.OutI64[(addr-emuOutI64Base)/8]), nil
	case addr >= emuOutF64Base && addr < emuOutF64Base+uint64(len(m.in.OutF64))*8:
		return math.Float64bits(m.in.OutF64[(addr-emuOutF64Base)/8]), nil
	case addr >= emuOutNullsBase && addr < emuOutNullsBase+uint64(len(m.in.OutNulls))*8:
		return m.in.OutNulls[(addr-emuOutNullsBase)/8], nil
	case addr >= emuOutBitmaskBase && addr < emuOutBitmaskBase+uint64(len(m.in.OutBitmask))*8:
		return m.in.OutBitmask[(addr-emuOutBitmaskBase)/8], nil
	}
	return 0, fmt.Errorf("OOB read64 addr=%#x", addr)
}

func (m *emuMem) writeU64(addr, val uint64) error {
	switch {
	case addr >= emuArgsBase+offOutCount && addr+8 <= emuArgsBase+batchArgsSize:
		binary.LittleEndian.PutUint64(m.args[addr-emuArgsBase:], val)
		return nil
	case addr >= emuSpillBase && addr+8 <= emuSpillBase+MaxOps*8:
		m.spill[(addr-emuSpillBase)/8] = int64(val)
		return nil
	case addr >= emuGSumBase && addr < emuGSumBase+uint64(len(m.in.GroupSums))*8:
		m.in.GroupSums[(addr-emuGSumBase)/8] = int64(val)
		return nil
	case addr >= emuGCntBase && addr < emuGCntBase+uint64(len(m.in.GroupCounts))*8:
		m.in.GroupCounts[(addr-emuGCntBase)/8] = val
		return nil
	case addr >= emuGMinBase && addr < emuGMinBase+uint64(len(m.in.GroupMins))*8:
		m.in.GroupMins[(addr-emuGMinBase)/8] = int64(val)
		return nil
	case addr >= emuGMaxBase && addr < emuGMaxBase+uint64(len(m.in.GroupMaxs))*8:
		m.in.GroupMaxs[(addr-emuGMaxBase)/8] = int64(val)
		return nil
	case addr >= emuHashKeysBase && addr < emuHashKeysBase+uint64(len(m.in.HashKeys))*8:
		m.in.HashKeys[(addr-emuHashKeysBase)/8] = int64(val)
		return nil
	case addr >= emuHashSumsBase && addr < emuHashSumsBase+uint64(len(m.in.HashSums))*8:
		m.in.HashSums[(addr-emuHashSumsBase)/8] = int64(val)
		return nil
	case addr >= emuHashCntsBase && addr < emuHashCntsBase+uint64(len(m.in.HashCounts))*8:
		m.in.HashCounts[(addr-emuHashCntsBase)/8] = val
		return nil
	case addr >= emuOutI64Base && addr < emuOutI64Base+uint64(len(m.in.OutI64))*8:
		m.in.OutI64[(addr-emuOutI64Base)/8] = int64(val)
		return nil
	case addr >= emuOutF64Base && addr < emuOutF64Base+uint64(len(m.in.OutF64))*8:
		m.in.OutF64[(addr-emuOutF64Base)/8] = math.Float64frombits(val)
		return nil
	case addr >= emuOutNullsBase && addr < emuOutNullsBase+uint64(len(m.in.OutNulls))*8:
		m.in.OutNulls[(addr-emuOutNullsBase)/8] = val
		return nil
	case addr >= emuOutBitmaskBase && addr < emuOutBitmaskBase+uint64(len(m.in.OutBitmask))*8:
		m.in.OutBitmask[(addr-emuOutBitmaskBase)/8] = val
		return nil
	}
	return fmt.Errorf("OOB/forbidden write64 addr=%#x", addr)
}

func (m *emuMem) writeU32(addr uint64, val uint32) error {
	if addr >= emuOutBase && addr+4 <= emuOutBase+uint64(len(m.in.OutIndices))*4 && (addr-emuOutBase)%4 == 0 {
		m.in.OutIndices[(addr-emuOutBase)/4] = val
		return nil
	}
	return fmt.Errorf("OOB write32 addr=%#x", addr)
}

func newEmuMem(p *Program, in *EvalInput, res *EvalResult) *emuMem {
	m := &emuMem{in: in, p: p}
	put := func(off int, v uint64) { binary.LittleEndian.PutUint64(m.args[off:], v) }
	put(offRowCount, uint64(in.RowCount))
	put(offRowBase, uint64(in.RowBase))
	for c := range p.NumCols {
		if len(in.F64Cols[c]) > 0 {
			put(offF64Cols+c*8, emuF64ColsBase+uint64(c)*emuStride)
		}
		if len(in.Cols[c]) > 0 {
			put(offCols+c*8, emuColsBase+uint64(c)*emuStride)
		}
		if len(in.ColNulls[c]) > 0 {
			put(offColNulls+c*8, emuNullBase+uint64(c)*emuStride)
		}
	}
	if len(in.Bitset) > 0 {
		put(offBitsetPtr, emuBitsetBase)
		if in.BitsetBits > 0 {
			put(offBitsetBits, in.BitsetBits)
		} else {
			put(offBitsetBits, uint64(len(in.Bitset))*64)
		}
	}
	put(offOutCount, res.Count)
	if p.Sink == SinkSumF64 || p.Sink == SinkMinMaxSumCountF64 {
		put(offOutSum, math.Float64bits(res.SumF64))
		put(offOutMin, math.Float64bits(res.MinF64))
		put(offOutMax, math.Float64bits(res.MaxF64))
	} else {
		put(offOutSum, uint64(res.Sum))
		put(offOutMin, uint64(res.Min))
		put(offOutMax, uint64(res.Max))
	}
	if res.HasMin {
		put(offHasMin, 1)
	}
	if p.Sink == SinkFilterIndices && len(in.OutIndices) > 0 {
		put(offOutIndices, emuOutBase)
	}
	if (p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount || p.Sink == SinkGroupCodeSumF64) && len(in.GroupSums) > 0 {
		put(offGroupSums, emuGSumBase)
		put(offGroupCounts, emuGCntBase)
		put(offMaxGroups, uint64(p.MaxGroups))
		if p.Sink == SinkGroupMinMaxSumCount {
			put(offGroupMins, emuGMinBase)
			put(offGroupMaxs, emuGMaxBase)
		}
	}
	if p.Sink == SinkHashGroupSum && len(in.HashKeys) > 0 {
		put(offHashKeysPtr, emuHashKeysBase)
		put(offHashSumsPtr, emuHashSumsBase)
		put(offHashCountsPtr, emuHashCntsBase)
		put(offHashCap, uint64(len(in.HashKeys)))
	}
	if res.HashOverflow {
		put(offHashOverflow, 1)
	}
	if p.Sink == SinkProjectI64 && len(in.OutI64) > 0 {
		put(offOutI64Ptr, emuOutI64Base)
	}
	if p.Sink == SinkProjectF64 && len(in.OutF64) > 0 {
		put(offOutF64Ptr, emuOutF64Base)
	}
	if (p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64) && len(in.OutNulls) > 0 {
		clear(in.OutNulls[:(in.RowCount+63)>>6])
		put(offOutNullsPtr, emuOutNullsBase)
	}
	if p.Sink == SinkFilterBitmask && len(in.OutBitmask) > 0 {
		clear(in.OutBitmask[:(in.RowCount+63)>>6])
		put(offOutBitmaskPtr, emuOutBitmaskBase)
	}
	put(offSpill, emuSpillBase)
	return m
}

func (m *emuMem) syncResult(res *EvalResult) {
	get := func(off int) uint64 { return binary.LittleEndian.Uint64(m.args[off:]) }
	res.Count = get(offOutCount)
	if m.p.Sink == SinkSumF64 || m.p.Sink == SinkMinMaxSumCountF64 {
		res.SumF64 = math.Float64frombits(get(offOutSum))
		res.MinF64 = math.Float64frombits(get(offOutMin))
		res.MaxF64 = math.Float64frombits(get(offOutMax))
	} else {
		res.Sum = int64(get(offOutSum))
		res.Min = int64(get(offOutMin))
		res.Max = int64(get(offOutMax))
	}
	res.HasMin = get(offHasMin) != 0
	res.HashOverflow = get(offHashOverflow) != 0
}

type x64Flags struct{ zf, sf, of, cf bool }

func (fl *x64Flags) setLogic(v uint64) {
	fl.zf, fl.sf, fl.of, fl.cf = v == 0, int64(v) < 0, false, false
}
func (fl *x64Flags) setSub(a, b uint64) {
	r := a - b
	fl.zf = r == 0
	fl.sf = int64(r) < 0
	fl.cf = a < b
	fl.of = (int64(a^b) < 0) && (int64(a^r) < 0)
}
func (fl *x64Flags) setAdd(a, b uint64) {
	r := a + b
	fl.zf = r == 0
	fl.sf = int64(r) < 0
	fl.cf = r < a
	fl.of = (int64(a^b) >= 0) && (int64(a^r) < 0)
}
func (fl x64Flags) eval(cond uint8) bool {
	switch cond {
	case x64CondE:
		return fl.zf
	case x64CondNE:
		return !fl.zf
	case x64CondB:
		return fl.cf
	case x64CondAE:
		return !fl.cf
	case x64CondBE:
		return fl.cf || fl.zf
	case x64CondL:
		return fl.sf != fl.of
	case x64CondGE:
		return fl.sf == fl.of
	case x64CondLE:
		return fl.zf || fl.sf != fl.of
	case x64CondG:
		return !fl.zf && fl.sf == fl.of
	}
	panic(fmt.Sprintf("unsupported cond %#x", cond))
}

func runAMD64Emu(code []byte, m *emuMem) error {
	var regs [16]uint64
	var ymms [16][4]uint64
	regs[x64RDI] = emuArgsBase
	var fl x64Flags
	ymmDirty := false
	pc := 0
	steps := 0
	const maxSteps = 2_000_000
	checkAllowed := func(r uint8) error {
		if !x64AllowedReg(r) {
			return fmt.Errorf("sandbox trap: touched forbidden register R%d at pc=%d", r, pc)
		}
		return nil
	}
	checkYMM := func(r uint8) error {
		if r > 7 {
			return fmt.Errorf("sandbox trap: touched forbidden YMM%d at pc=%d", r, pc)
		}
		return nil
	}

	for {
		if steps++; steps > maxSteps {
			return fmt.Errorf("emulator step cap exceeded")
		}
		if pc < 0 || pc >= len(code) {
			return fmt.Errorf("pc out of bounds: %d", pc)
		}
		b0 := code[pc]
		if b0 == 0xC3 {
			if ymmDirty {
				return fmt.Errorf("sandbox trap: RET reached without VZEROUPPER while YMM upper lanes dirty at pc=%d", pc)
			}
			return nil
		}
		// VEX2: VZEROUPPER (C5 F8 77)
		if b0 == 0xC5 {
			if pc+3 > len(code) || code[pc+1] != x64VZeroUpperB1 || code[pc+2] != x64VZeroUpperB2 {
				return fmt.Errorf("unexpected VEX2 instruction at pc=%d", pc)
			}
			for r := range 16 {
				ymms[r][2], ymms[r][3] = 0, 0
			}
			ymmDirty = false
			pc += 3
			continue
		}
		// VEX3 AVX2
		if b0 == 0xC4 {
			b1, b2, op, modrm := code[pc+1], code[pc+2], code[pc+3], code[pc+4]
			rexR := ((^b1) >> 7) & 1
			rexX := ((^b1) >> 6) & 1
			rexB := ((^b1) >> 5) & 1
			mmmmm := b1 & 0x1F
			w := (b2 >> 7) & 1
			vvvv := ((^b2) >> 3) & 0x0F
			l := (b2 >> 2) & 1
			pp := b2 & 3
			reg := (rexR << 3) | ((modrm >> 3) & 7)
			rm := (rexB << 3) | (modrm & 7)
			nextPC := pc + 5

			switch {
			case (mmmmm == vexMap0F && w == 0 && l == 1 && pp == vexPPF3 && op == 0x6F) ||
				(mmmmm == vexMap0F && w == 0 && l == 1 && pp == vexPP66 && op == 0x10): // VMOVDQU / VMOVUPD ymm, [base+idx*8]
				sib := code[pc+5]
				nextPC = pc + 6
				idx := (rexX << 3) | ((sib >> 3) & 7)
				base := (rexB << 3) | (sib & 7)
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkAllowed(base); err != nil {
					return err
				}
				if err := checkAllowed(idx); err != nil {
					return err
				}
				addr := regs[base] + (regs[idx] << (sib >> 6))
				for lane := range 4 {
					val, err := m.readU64(addr + uint64(lane)*8)
					if err != nil {
						return err
					}
					ymms[reg][lane] = val
				}
				ymmDirty = true
			case mmmmm == vexMap0F38 && w == 0 && l == 1 && pp == vexPP66 && op == 0x19: // VBROADCASTSD ymm, xmm
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				val := ymms[rm][0]
				ymms[reg] = [4]uint64{val, val, val, val}
				ymmDirty = true
			case mmmmm == vexMap0F && w == 0 && l == 1 && pp == vexPP66 &&
				(op == 0x58 || op == 0x5C || op == 0x59 || op == 0x5E || op == 0x57 || op == 0x54): // VADDPD/VSUBPD/VMULPD/VDIVPD/VXORPD/VANDPD
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(vvvv); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				for lane := range 4 {
					ua, ub := ymms[vvvv][lane], ymms[rm][lane]
					fa, fb := math.Float64frombits(ua), math.Float64frombits(ub)
					switch op {
					case 0x58:
						ymms[reg][lane] = math.Float64bits(fa + fb)
					case 0x5C:
						ymms[reg][lane] = math.Float64bits(fa - fb)
					case 0x59:
						ymms[reg][lane] = math.Float64bits(fa * fb)
					case 0x5E:
						ymms[reg][lane] = math.Float64bits(fa / fb)
					case 0x57:
						ymms[reg][lane] = ua ^ ub
					case 0x54:
						ymms[reg][lane] = ua & ub
					}
				}
				ymmDirty = true
			case mmmmm == vexMap0F && w == 0 && l == 0 && pp == vexPPF2 &&
				(op == 0x58 || op == 0x5C || op == 0x59 || op == 0x5E || op == 0x51): // VADDSD/VSUBSD/VMULSD/VDIVSD/VSQRTSD
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(vvvv); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				fa, fb := math.Float64frombits(ymms[vvvv][0]), math.Float64frombits(ymms[rm][0])
				var out float64
				switch op {
				case 0x58:
					out = fa + fb
				case 0x5C:
					out = fa - fb
				case 0x59:
					out = fa * fb
				case 0x5E:
					out = fa / fb
				case 0x51:
					out = math.Sqrt(fb)
				}
				ymms[reg][0] = math.Float64bits(out)
			case mmmmm == vexMap0F && w == 1 && vvvv == 0 && l == 0 && pp == vexPPF2 && op == 0x2C: // VCVTTSD2SI
				if !x64AllowedReg(reg) || reg == x64RDI {
					return fmt.Errorf("sandbox trap: invalid VCVTTSD2SI r=R%d", reg)
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				regs[reg] = uint64(F64ToI64Trunc(math.Float64frombits(ymms[rm][0])))
			case mmmmm == vexMap0F && w == 0 && op == 0xC2 && ((l == 1 && pp == vexPP66) || (l == 0 && pp == vexPPF2)): // VCMPPD / VCMPSD
				pred := code[pc+5]
				nextPC = pc + 6
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(vvvv); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				lanes := 1
				if l == 1 {
					lanes = 4
					ymmDirty = true
				}
				for lane := range lanes {
					fa, fb := math.Float64frombits(ymms[vvvv][lane]), math.Float64frombits(ymms[rm][lane])
					ok := false
					switch pred {
					case 0:
						ok = fa == fb
					case 1:
						ok = fa < fb
					case 2:
						ok = fa <= fb
					case 4:
						ok = fa != fb
					case 13:
						ok = fa >= fb
					case 14:
						ok = fa > fb
					default:
						return fmt.Errorf("unsupported VCMP pred %d", pred)
					}
					if ok {
						ymms[reg][lane] = ^uint64(0)
					} else {
						ymms[reg][lane] = 0
					}
				}
			case mmmmm == vexMap0F && w == 1 && l == 0 && pp == vexPPF2 && op == 0x2A: // VCVTSI2SD
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(vvvv); err != nil {
					return err
				}
				if err := checkAllowed(rm); err != nil {
					return err
				}
				ymms[reg][0] = math.Float64bits(float64(int64(regs[rm])))
			case mmmmm == vexMap0F3A && w == 0 && l == 1 && pp == vexPP66 && op == 0x19: // VEXTRACTF128
				imm := code[pc+5]
				nextPC = pc + 6
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				if imm == 0 {
					ymms[rm] = [4]uint64{ymms[reg][0], ymms[reg][1], 0, 0}
				} else {
					ymms[rm] = [4]uint64{ymms[reg][2], ymms[reg][3], 0, 0}
				}
				ymmDirty = true
			case mmmmm == vexMap0F && w == 1 && l == 0 && pp == vexPP66 && op == 0x6E: // VMOVQ xmm, r64
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkAllowed(rm); err != nil {
					return err
				}
				ymms[reg] = [4]uint64{regs[rm], 0, 0, 0}
			case mmmmm == vexMap0F && w == 1 && l == 0 && pp == vexPP66 && op == 0x7E: // VMOVQ r64, xmm
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkAllowed(rm); err != nil {
					return err
				}
				regs[rm] = ymms[reg][0]
			case mmmmm == vexMap0F38 && w == 0 && l == 1 && pp == vexPP66 && op == 0x59: // VPBROADCASTQ ymm, xmm
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				val := ymms[rm][0]
				ymms[reg] = [4]uint64{val, val, val, val}
				ymmDirty = true
			case mmmmm == vexMap0F && w == 0 && l == 1 && pp == vexPP66: // VPADDQ/VPSUBQ/VPAND/VPOR/VPXOR
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(vvvv); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				for lane := range 4 {
					a, b := ymms[vvvv][lane], ymms[rm][lane]
					switch op {
					case 0xD4:
						ymms[reg][lane] = a + b
					case 0xFB:
						ymms[reg][lane] = a - b
					case 0xDB:
						ymms[reg][lane] = a & b
					case 0xEB:
						ymms[reg][lane] = a | b
					case 0xEF:
						ymms[reg][lane] = a ^ b
					default:
						return fmt.Errorf("unsupported AVX2 0F op %#x", op)
					}
				}
				ymmDirty = true
			case mmmmm == vexMap0F38 && w == 0 && l == 1 && pp == vexPP66 && (op == 0x29 || op == 0x37): // VPCMPEQQ / VPCMPGTQ
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(vvvv); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				for lane := range 4 {
					a, b := ymms[vvvv][lane], ymms[rm][lane]
					match := false
					if op == 0x29 {
						match = a == b
					} else {
						match = int64(a) > int64(b)
					}
					if match {
						ymms[reg][lane] = ^uint64(0)
					} else {
						ymms[reg][lane] = 0
					}
				}
				ymmDirty = true
			case mmmmm == vexMap0F3A && w == 0 && l == 1 && pp == vexPP66 && op == 0x4C: // VPBLENDVB
				imm := code[pc+5]
				nextPC = pc + 6
				maskReg := imm >> 4
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(vvvv); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				if err := checkYMM(maskReg); err != nil {
					return err
				}
				for lane := range 4 {
					var out uint64
					a, b, mk := ymms[vvvv][lane], ymms[rm][lane], ymms[maskReg][lane]
					for bi := range 8 {
						sh := uint(bi * 8)
						if ((mk >> sh) & 0x80) != 0 {
							out |= ((b >> sh) & 0xFF) << sh
						} else {
							out |= ((a >> sh) & 0xFF) << sh
						}
					}
					ymms[reg][lane] = out
				}
				ymmDirty = true
			case mmmmm == vexMap0F3A && w == 0 && l == 1 && pp == vexPP66 && op == 0x39: // VEXTRACTI128
				imm := code[pc+5]
				nextPC = pc + 6
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				if imm == 0 {
					ymms[rm] = [4]uint64{ymms[reg][0], ymms[reg][1], 0, 0}
				} else {
					ymms[rm] = [4]uint64{ymms[reg][2], ymms[reg][3], 0, 0}
				}
				ymmDirty = true
			case mmmmm == vexMap0F && w == 0 && l == 0 && pp == vexPP66 && op == 0x6D: // VPUNPCKHQDQ xmm
				if err := checkYMM(reg); err != nil {
					return err
				}
				if err := checkYMM(vvvv); err != nil {
					return err
				}
				if err := checkYMM(rm); err != nil {
					return err
				}
				ymms[reg] = [4]uint64{ymms[vvvv][1], ymms[rm][1], 0, 0}
			default:
				return fmt.Errorf("unsupported VEX3 map=%d w=%d l=%d pp=%d op=%#x at pc=%d", mmmmm, w, l, pp, op, pc)
			}
			pc = nextPC
			continue
		}
		if b0 == 0xE9 {
			rel := int32(binary.LittleEndian.Uint32(code[pc+1 : pc+5]))
			pc = pc + 5 + int(rel)
			continue
		}
		if b0 == 0x0F && code[pc+1] >= 0x80 && code[pc+1] <= 0x8F {
			cond := code[pc+1] & 0x0F
			rel := int32(binary.LittleEndian.Uint32(code[pc+2 : pc+6]))
			if fl.eval(cond) {
				pc = pc + 6 + int(rel)
			} else {
				pc += 6
			}
			continue
		}
		if b0 < 0x40 || b0 > 0x4F {
			return fmt.Errorf("unexpected opcode byte %#x at pc=%d", b0, pc)
		}
		rexR := (b0 >> 2) & 1
		rexX := (b0 >> 1) & 1
		rexB := b0 & 1
		op := code[pc+1]
		pos := pc + 2

		if op >= 0xB8 && op <= 0xBF {
			rd := (rexB << 3) | (op - 0xB8)
			if err := checkAllowed(rd); err != nil {
				return err
			}
			regs[rd] = binary.LittleEndian.Uint64(code[pos : pos+8])
			pc = pos + 8
			continue
		}
		if op == 0x0F {
			op2 := code[pos]
			modrm := code[pos+1]
			reg := (rexR << 3) | ((modrm >> 3) & 7)
			rm := (rexB << 3) | (modrm & 7)
			if err := checkAllowed(reg); err != nil {
				return err
			}
			if err := checkAllowed(rm); err != nil {
				return err
			}
			switch {
			case op2 == 0xAF: // IMUL
				regs[reg] = uint64(int64(regs[reg]) * int64(regs[rm]))
			case op2 == 0xB6: // MOVZX r32, r8
				regs[reg] = uint64(byte(regs[rm]))
			case op2 >= 0x40 && op2 <= 0x4F: // CMOVcc
				if fl.eval(op2 & 0x0F) {
					regs[reg] = regs[rm]
				}
			case op2 >= 0x90 && op2 <= 0x9F: // SETcc
				var v uint64
				if fl.eval(op2 & 0x0F) {
					v = 1
				}
				regs[rm] = (regs[rm] &^ 0xFF) | v
			default:
				return fmt.Errorf("unsupported 0F %#x", op2)
			}
			pc = pos + 2
			continue
		}
		modrm := code[pos]
		pos++
		mod := modrm >> 6
		reg := (rexR << 3) | ((modrm >> 3) & 7)
		rm := (rexB << 3) | (modrm & 7)
		isSIB := (op == 0x8B || op == 0x89) && mod == 0 && (modrm&7) == 4
		if !isSIB {
			if err := checkAllowed(rm); err != nil {
				return err
			}
		}
		switch op {
		case 0x01:
			a, b := regs[rm], regs[reg]
			fl.setAdd(a, b)
			regs[rm] = a + b
		case 0x09:
			v := regs[rm] | regs[reg]
			fl.setLogic(v)
			regs[rm] = v
		case 0x21:
			v := regs[rm] & regs[reg]
			fl.setLogic(v)
			regs[rm] = v
		case 0x29:
			a, b := regs[rm], regs[reg]
			fl.setSub(a, b)
			regs[rm] = a - b
		case 0x31:
			v := regs[rm] ^ regs[reg]
			fl.setLogic(v)
			regs[rm] = v
		case 0x39:
			fl.setSub(regs[rm], regs[reg])
		case 0x85:
			fl.setLogic(regs[rm] & regs[reg])
		case 0x83:
			imm := uint64(int64(int8(code[pos])))
			pos++
			fl.setAdd(regs[rm], imm)
			regs[rm] += imm
		case 0xC1:
			sh := uint(code[pos] & 63)
			pos++
			sub := (modrm >> 3) & 7
			if sub == 4 {
				regs[rm] <<= sh
			} else if sub == 5 {
				regs[rm] >>= sh
			} else {
				regs[rm] = uint64(int64(regs[rm]) >> sh)
			}
		case 0xD3:
			sh := uint(regs[x64RCX] & 63)
			sub := (modrm >> 3) & 7
			if sub == 4 {
				regs[rm] <<= sh
			} else if sub == 5 {
				regs[rm] >>= sh
			} else {
				regs[rm] = uint64(int64(regs[rm]) >> sh)
			}
		case 0xF7:
			sub := (modrm >> 3) & 7
			if sub == 3 {
				a := regs[rm]
				fl.setSub(0, a)
				regs[rm] = 0 - a
			} else if sub == 5 {
				if err := checkAllowed(x64RAX); err != nil {
					return err
				}
				if err := checkAllowed(x64RDX); err != nil {
					return err
				}
				x := int64(regs[x64RAX])
				y := int64(regs[rm])
				hi, lo := bits.Mul64(uint64(x), uint64(y))
				if x < 0 {
					hi -= uint64(y)
				}
				if y < 0 {
					hi -= uint64(x)
				}
				regs[x64RAX] = lo
				regs[x64RDX] = hi
			} else {
				return fmt.Errorf("unsupported 0xF7 /%d", sub)
			}
		case 0x8B, 0x89:
			if err := checkAllowed(reg); err != nil {
				return err
			}
			if mod == 3 {
				if op == 0x8B {
					regs[reg] = regs[rm]
				} else {
					regs[rm] = regs[reg]
				}
			} else if mod == 2 {
				disp := int64(int32(binary.LittleEndian.Uint32(code[pos : pos+4])))
				pos += 4
				addr := uint64(int64(regs[rm]) + disp)
				if op == 0x8B {
					v, err := m.readU64(addr)
					if err != nil {
						return err
					}
					regs[reg] = v
				} else {
					if err := m.writeU64(addr, regs[reg]); err != nil {
						return err
					}
				}
			} else if mod == 0 && (modrm&7) == 4 {
				sib := code[pos]
				pos++
				base := (rexB << 3) | (sib & 7)
				idx := (rexX << 3) | ((sib >> 3) & 7)
				if err := checkAllowed(base); err != nil {
					return err
				}
				if err := checkAllowed(idx); err != nil {
					return err
				}
				scale := uint(sib >> 6)
				addr := regs[base] + (regs[idx] << scale)
				if op == 0x8B {
					v, err := m.readU64(addr)
					if err != nil {
						return err
					}
					regs[reg] = v
				} else if scale == 2 {
					if err := m.writeU32(addr, uint32(regs[reg])); err != nil {
						return err
					}
				} else {
					if err := m.writeU64(addr, regs[reg]); err != nil {
						return err
					}
				}
			} else {
				return fmt.Errorf("unsupported MOV mod=%d", mod)
			}
		default:
			return fmt.Errorf("unsupported opcode %#x", op)
		}
		pc = pos
	}
}

func TestAMD64EmulatorDifferentialFuzz20000(t *testing.T) {
	rng := rand.New(rand.NewPCG(2026, 7777))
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
		codeNull, err := vp.EmitAMD64()
		if err != nil {
			t.Fatalf("iter %d EmitAMD64: %v", iter, err)
		}
		codeNoNull, err := vp.EmitAMD64NoNull()
		if err != nil {
			t.Fatalf("iter %d EmitAMD64NoNull: %v", iter, err)
		}
		rows := rowSchedule[iter%len(rowSchedule)]
		for pass := range 2 {
			inA := EvalInput{RowCount: rows, RowBase: iter & 255, Cols: cols, OutIndices: idxA, GroupSums: gSumA, GroupCounts: gCntA, GroupMins: gMinA, GroupMaxs: gMaxA}
			inB := EvalInput{RowCount: rows, RowBase: iter & 255, Cols: cols, OutIndices: idxB, GroupSums: gSumB, GroupCounts: gCntB, GroupMins: gMinB, GroupMaxs: gMaxB}
			code := codeNoNull
			if pass == 1 {
				code = codeNull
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
			mem := newEmuMem(p, &inB, &resB)
			if err := runAMD64Emu(code, mem); err != nil {
				t.Fatalf("iter %d pass %d emu trap (rows=%d sink=%d): %v", iter, pass, rows, p.Sink, err)
			}
			mem.syncResult(&resB)
			if resA != resB {
				t.Fatalf("iter %d pass %d rows=%d sink=%d filt=%d val=%d mismatch:\n  nodes=%+v\n  spill[0..20]=%v\n  interp=%+v\n  emu=%+v", iter, pass, rows, p.Sink, p.FilterNode, p.ValueNode, p.Nodes, mem.spill[:len(p.Nodes)], resA, resB)
			}
			if p.Sink == SinkFilterIndices && !slices.Equal(idxA[:resA.Count], idxB[:resB.Count]) {
				t.Fatalf("iter %d pass %d filter indices mismatch", iter, pass)
			}
			if (p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount) &&
				(!slices.Equal(gSumA[:p.MaxGroups], gSumB[:p.MaxGroups]) || !slices.Equal(gCntA[:p.MaxGroups], gCntB[:p.MaxGroups])) {
				t.Fatalf("iter %d pass %d group sum/count mismatch", iter, pass)
			}
			if p.Sink == SinkGroupMinMaxSumCount &&
				(!slices.Equal(gMinA[:p.MaxGroups], gMinB[:p.MaxGroups]) || !slices.Equal(gMaxA[:p.MaxGroups], gMaxB[:p.MaxGroups])) {
				t.Fatalf("iter %d pass %d group min/max mismatch", iter, pass)
			}
		}
	}
	t.Logf("20,000 AMD64 emulated executions (10k nullable + 10k 4x-unrolled NOT-NULL) passed 100%%")
}

func TestAMD64VerifierNegativeSecurity(t *testing.T) {
	cases := []struct {
		name string
		code []byte
	}{
		{"syscall", []byte{0x0F, 0x05, 0xC3}},
		{"int80", []byte{0xCD, 0x80, 0xC3}},
		{"call_rel32", []byte{0xE8, 0, 0, 0, 0, 0xC3}},
		{"indirect_jmp_rax", []byte{0xFF, 0xE0, 0xC3}},
		{"write_r14_g", []byte{0x49, 0xC7, 0xC6, 0, 0, 0, 0, 0xC3}},
		{"mov_r14_imm64", []byte{0x49, 0xBE, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"mov_rbx_imm64", []byte{0x48, 0xBB, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"mov_rbp_imm64", []byte{0x48, 0xBD, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"mov_rsp_imm64", []byte{0x48, 0xBC, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"mov_r15_imm64", []byte{0x49, 0xBF, 0, 0, 0, 0, 0, 0, 0, 0, 0xC3}},
		{"missing_ret", []byte{0x48, 0x31, 0xC0}},
		{"empty", nil},
	}
	for _, tc := range cases {
		if err := VerifyAMD64Code(tc.code); err == nil {
			t.Errorf("VerifyAMD64Code(%s) unexpectedly accepted %x", tc.name, tc.code)
		}
	}
}

func TestAMD64AVX2ExpandedOps(t *testing.T) {
	const maxRows = 69
	var cols [MaxCols][]int64
	edge := []int64{math.MinInt64, math.MinInt64 + 1, -100, -1, 0, 1, 42, math.MaxInt64 - 1, math.MaxInt64}
	for c := range 2 {
		cols[c] = make([]int64, maxRows)
		for r := range maxRows {
			if r < len(edge) {
				cols[c][r] = edge[(r+c*3)%len(edge)]
			} else {
				cols[c][r] = int64((r*53+c*19)%200) - 100
			}
		}
	}

	progs := []struct {
		name string
		p    *Program
	}{
		{"neg_sum", &Program{NumCols: 1, FilterNode: -1, ValueNode: 1, Sink: SinkSumI64, Nodes: []Node{ColRef(0), Unary(OpNeg, 0)}}},
		{"coalesce_sum", &Program{NumCols: 2, FilterNode: -1, ValueNode: 2, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpCoalesce, 0, 1)}}},
		{"ne_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpNe, 0, 1)}}},
		{"distinct_sum", &Program{NumCols: 2, FilterNode: 2, ValueNode: 0, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpIsDistinctFrom, 0, 1)}}},
		{"lt_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpLt, 0, 1)}}},
		{"le_sum", &Program{NumCols: 2, FilterNode: 2, ValueNode: 1, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpLe, 0, 1)}}},
		{"ge_count", &Program{NumCols: 2, FilterNode: 2, ValueNode: -1, Sink: SinkCount, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpGe, 0, 1)}}},
		{"not_eq_sum", &Program{NumCols: 2, FilterNode: 3, ValueNode: 0, Sink: SinkSumI64, Nodes: []Node{ColRef(0), ColRef(1), Binary(OpEq, 0, 1), Unary(OpNot, 2)}}},
	}

	for _, tc := range progs {
		vp, err := VerifyIR(tc.p)
		if err != nil {
			t.Fatalf("%s VerifyIR: %v", tc.name, err)
		}
		if !vp.EligibleForAMD64AVX2() {
			t.Fatalf("%s expected EligibleForAMD64AVX2", tc.name)
		}
		code, err := vp.EmitAMD64AVX2()
		if err != nil {
			t.Fatalf("%s EmitAMD64AVX2: %v", tc.name, err)
		}
		for _, rows := range []int{0, 1, 2, 3, 4, 5, 17, 65, maxRows} {
			in := EvalInput{RowCount: rows, Cols: cols}
			var want, got EvalResult
			if err := EvalInterpreted(tc.p, &in, &want); err != nil {
				t.Fatalf("%s rows=%d interp: %v", tc.name, rows, err)
			}
			mem := newEmuMem(tc.p, &in, &got)
			if err := runAMD64Emu(code, mem); err != nil {
				t.Fatalf("%s rows=%d emu: %v", tc.name, rows, err)
			}
			mem.syncResult(&got)
			if got != want {
				t.Fatalf("%s rows=%d mismatch: got=%+v want=%+v", tc.name, rows, got, want)
			}
		}
	}
}
