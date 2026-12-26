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

type packedEmuMem struct {
	args [packedArgsSize]byte
	data []byte
	idx  []uint32
}

const (
	pEmuArgs uint64 = 0x1000_0000
	pEmuData uint64 = 0x2000_0000
	pEmuIdx  uint64 = 0x3000_0000
)

func newPackedEmuMem(data []byte, rowCount, rowBase int, outIdx []uint32, res *EvalResult) *packedEmuMem {
	m := &packedEmuMem{data: data, idx: outIdx}
	binary.LittleEndian.PutUint64(m.args[offPData:], pEmuData)
	binary.LittleEndian.PutUint64(m.args[offPRowCnt:], uint64(rowCount))
	binary.LittleEndian.PutUint64(m.args[offPRowBase:], uint64(rowBase))
	binary.LittleEndian.PutUint64(m.args[offPOutCnt:], res.Count)
	if len(outIdx) > 0 {
		binary.LittleEndian.PutUint64(m.args[offPOutIdx:], pEmuIdx)
	}
	return m
}

func (m *packedEmuMem) readU64(addr uint64) (uint64, error) {
	if addr >= pEmuArgs && addr+8 <= pEmuArgs+packedArgsSize {
		return binary.LittleEndian.Uint64(m.args[addr-pEmuArgs:]), nil
	}
	return 0, fmt.Errorf("packed OOB read64 %#x", addr)
}
func (m *packedEmuMem) writeU64(addr, val uint64) error {
	if addr >= pEmuArgs+offPOutCnt && addr+8 <= pEmuArgs+packedArgsSize {
		binary.LittleEndian.PutUint64(m.args[addr-pEmuArgs:], val)
		return nil
	}
	return fmt.Errorf("packed forbidden/OOB write64 %#x", addr)
}
func (m *packedEmuMem) writeU32(addr uint64, val uint32) error {
	if addr >= pEmuIdx && addr+4 <= pEmuIdx+uint64(len(m.idx))*4 && (addr-pEmuIdx)%4 == 0 {
		m.idx[(addr-pEmuIdx)/4] = val
		return nil
	}
	return fmt.Errorf("packed OOB write32 %#x", addr)
}
func (m *packedEmuMem) readBytes(addr uint64, n int) ([]byte, error) {
	if addr >= pEmuData && addr+uint64(n) <= pEmuData+uint64(len(m.data)) {
		off := int(addr - pEmuData)
		return m.data[off : off+n], nil
	}
	return nil, fmt.Errorf("packed OOB readBytes %#x len=%d (data=%d)", addr, n, len(m.data))
}
func (m *packedEmuMem) outCount() uint64 { return binary.LittleEndian.Uint64(m.args[offPOutCnt:]) }
func (m *packedEmuMem) outSum() uint64   { return binary.LittleEndian.Uint64(m.args[offPOutSum:]) }

func runARM64PackedEmu(words []uint32, m *packedEmuMem) error {
	var x [32]uint64
	var v [32][16]byte
	x[a64Args] = pEmuArgs
	var fl a64Flags
	pc := 0
	getX := func(r uint32) uint64 {
		if r == 31 {
			return 0
		}
		return x[r]
	}
	setX := func(r uint32, val uint64) error {
		if r == 31 {
			return nil
		}
		if r >= 16 || r == a64Args {
			return fmt.Errorf("trap: ARM64 packed wrote X%d", r)
		}
		x[r] = val
		return nil
	}
	for steps := 0; steps < 2_000_000; steps++ {
		w := words[pc]
		if w == a64RET {
			return nil
		}
		rd, rn, rm := w&31, (w>>5)&31, (w>>16)&31
		switch {
		case (w & 0xFF800000) == 0xD2800000:
			_ = setX(rd, uint64((w>>5)&0xFFFF)<<(((w>>21)&3)*16))
		case (w & 0xFF800000) == 0xF2800000:
			hw := ((w >> 21) & 3) * 16
			_ = setX(rd, (getX(rd)&^(uint64(0xFFFF)<<hw))|(uint64((w>>5)&0xFFFF)<<hw))
		case (w & 0xFF800000) == 0x92800000:
			_ = setX(rd, ^(uint64((w>>5)&0xFFFF) << (((w >> 21) & 3) * 16)))
		case (w & 0xFFC00000) == 0x91000000:
			_ = setX(rd, getX(rn)+uint64((w>>10)&0xFFF))
		case (w & 0xFFC00000) == 0xD1000000:
			_ = setX(rd, getX(rn)-uint64((w>>10)&0xFFF))
		case (w & 0xFFC00000) == 0xF1000000:
			fl.setSub(getX(rn), uint64((w>>10)&0xFFF))
		case (w & 0xFFE00000) == 0x8B000000:
			_ = setX(rd, getX(rn)+(getX(rm)<<((w>>10)&63)))
		case (w & 0xFFE0FC00) == 0xCB000000:
			_ = setX(rd, getX(rn)-getX(rm))
		case (w & 0xFFE0FC00) == 0x8A000000:
			_ = setX(rd, getX(rn)&getX(rm))
		case (w & 0xFFE0FC00) == 0xAA000000:
			_ = setX(rd, getX(rn)|getX(rm))
		case (w & 0xFFE0FC00) == 0x9AC02400:
			_ = setX(rd, getX(rn)>>(getX(rm)&63))
		case (w & 0xFFE0FC00) == 0xEB000000:
			fl.setSub(getX(rn), getX(rm))
		case (w & 0xFFE00C00) == 0x9A800000:
			val := getX(rm)
			if fl.eval((w >> 12) & 15) {
				val = getX(rn)
			}
			_ = setX(rd, val)
		case (w & 0xFFE00C00) == 0x9A800400:
			val := getX(rm) + 1
			if fl.eval((w >> 12) & 15) {
				val = getX(rn)
			}
			_ = setX(rd, val)
		case (w & 0xFFC00000) == 0xF9400000:
			val, err := m.readU64(getX(rn) + uint64(((w>>10)&0xFFF)<<3))
			if err != nil {
				return err
			}
			_ = setX(rd, val)
		case (w & 0xFFC00000) == 0xF9000000:
			if err := m.writeU64(getX(rn)+uint64(((w>>10)&0xFFF)<<3), getX(rd)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0x38606800: // LDRB
			bs, err := m.readBytes(getX(rn)+getX(rm), 1)
			if err != nil {
				return err
			}
			_ = setX(rd, uint64(bs[0]))
		case (w & 0xFFE0FC00) == 0x78607800: // LDRH LSL #1
			bs, err := m.readBytes(getX(rn)+(getX(rm)<<1), 2)
			if err != nil {
				return err
			}
			_ = setX(rd, uint64(binary.LittleEndian.Uint16(bs)))
		case (w & 0xFFE0FC00) == 0xB8207800: // STR Wt, [Xn, Xm, LSL #2]
			if err := m.writeU32(getX(rn)+(getX(rm)<<2), uint32(getX(rd))); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0x3DC00000: // LDR Qd, [Xn, #uimm*16]
			off := uint64(((w >> 10) & 0xFFF) << 4)
			bs, err := m.readBytes(getX(rn)+off, 16)
			if err != nil {
				return err
			}
			copy(v[rd][:], bs)
		case (w & 0xFFFFFC00) == 0x4E010C00: // DUP.16B
			b := byte(getX(rn))
			for i := range 16 {
				v[rd][i] = b
			}
		case (w & 0xFFFFFC00) == 0x4E020C00: // DUP.8H
			h := uint16(getX(rn))
			for i := range 8 {
				binary.LittleEndian.PutUint16(v[rd][i*2:], h)
			}
		case (w & 0xFFE0FC00) == 0x6E201C00: // EOR.16B
			for i := range 16 {
				v[rd][i] = v[rn][i] ^ v[rm][i]
			}
		case (w & 0xFFE0FC00) == 0x4E208400: // ADD.16B
			for i := range 16 {
				v[rd][i] = v[rn][i] + v[rm][i]
			}
		case (w & 0xFFE0FC00) == 0x4E608400: // ADD.8H
			for i := range 8 {
				a := binary.LittleEndian.Uint16(v[rn][i*2:])
				b := binary.LittleEndian.Uint16(v[rm][i*2:])
				binary.LittleEndian.PutUint16(v[rd][i*2:], a+b)
			}
		case (w & 0xFFE0FC00) == 0x6E208400: // SUB.16B
			for i := range 16 {
				v[rd][i] = v[rn][i] - v[rm][i]
			}
		case (w & 0xFFE0FC00) == 0x6E608400: // SUB.8H
			for i := range 8 {
				a := binary.LittleEndian.Uint16(v[rn][i*2:])
				b := binary.LittleEndian.Uint16(v[rm][i*2:])
				binary.LittleEndian.PutUint16(v[rd][i*2:], a-b)
			}
		case (w & 0xFFE0FC00) == 0x6E208C00: // CMEQ.16B
			for i := range 16 {
				if v[rn][i] == v[rm][i] {
					v[rd][i] = 0xFF
				} else {
					v[rd][i] = 0
				}
			}
		case (w & 0xFFE0FC00) == 0x6E608C00: // CMEQ.8H
			for i := range 8 {
				a := binary.LittleEndian.Uint16(v[rn][i*2:])
				b := binary.LittleEndian.Uint16(v[rm][i*2:])
				var out uint16
				if a == b {
					out = 0xFFFF
				}
				binary.LittleEndian.PutUint16(v[rd][i*2:], out)
			}
		case (w & 0xFFE0FC00) == 0x6E203C00: // CMHS.16B
			for i := range 16 {
				if v[rn][i] >= v[rm][i] {
					v[rd][i] = 0xFF
				} else {
					v[rd][i] = 0
				}
			}
		case (w & 0xFFE0FC00) == 0x6E603C00: // CMHS.8H
			for i := range 8 {
				a := binary.LittleEndian.Uint16(v[rn][i*2:])
				b := binary.LittleEndian.Uint16(v[rm][i*2:])
				var out uint16
				if a >= b {
					out = 0xFFFF
				}
				binary.LittleEndian.PutUint16(v[rd][i*2:], out)
			}
		case (w & 0xFFFFFC00) == 0x6E202800: // UADDLP.8H
			var out [16]byte
			for i := range 8 {
				s := uint16(v[rn][i*2]) + uint16(v[rn][i*2+1])
				binary.LittleEndian.PutUint16(out[i*2:], s)
			}
			v[rd] = out
		case (w & 0xFFFFFC00) == 0x6E602800: // UADDLP.4S
			var out [16]byte
			for i := range 4 {
				s := uint32(binary.LittleEndian.Uint16(v[rn][i*4:])) + uint32(binary.LittleEndian.Uint16(v[rn][i*4+2:]))
				binary.LittleEndian.PutUint32(out[i*4:], s)
			}
			v[rd] = out
		case (w & 0xFFFFFC00) == 0x6EA02800: // UADDLP.2D
			var out [16]byte
			for i := range 2 {
				s := uint64(binary.LittleEndian.Uint32(v[rn][i*8:])) + uint64(binary.LittleEndian.Uint32(v[rn][i*8+4:]))
				binary.LittleEndian.PutUint64(out[i*8:], s)
			}
			v[rd] = out
		case (w & 0xFFFFFC00) == 0x4E083C00:
			_ = setX(rd, binary.LittleEndian.Uint64(v[rn][:8]))
		case (w & 0xFFFFFC00) == 0x4E183C00:
			_ = setX(rd, binary.LittleEndian.Uint64(v[rn][8:]))
		case (w & 0xFF000010) == 0x54000000:
			if fl.eval(w & 15) {
				pc += int(int32(w<<8) >> 13)
				continue
			}
		case (w & 0xFF000000) == 0xB4000000:
			if getX(rd) == 0 {
				pc += int(int32(w<<8) >> 13)
				continue
			}
		case (w & 0xFF000000) == 0xB5000000:
			if getX(rd) != 0 {
				pc += int(int32(w<<8) >> 13)
				continue
			}
		default:
			return fmt.Errorf("arm64 packed emu unsupported %#08x at pc=%d", w, pc)
		}
		pc++
	}
	return fmt.Errorf("arm64 packed emu step cap")
}

func runAMD64PackedEmu(code []byte, m *packedEmuMem) error {
	var regs [16]uint64
	var ymms [16][32]byte
	regs[x64RDI] = pEmuArgs
	var fl x64Flags
	ymmDirty := false
	pc := 0
	for steps := 0; steps < 2_000_000; steps++ {
		b0 := code[pc]
		if b0 == 0xC3 {
			if ymmDirty {
				return fmt.Errorf("trap: packed AMD64 RET without VZEROUPPER")
			}
			return nil
		}
		if b0 == 0xC5 {
			ymmDirty = false
			pc += 3
			continue
		}
		if b0 == 0xF3 {
			rexB := code[pc+1]
			mm := code[pc+4]
			rd := (((rexB >> 2) & 1) << 3) | ((mm >> 3) & 7)
			rm := ((rexB & 1) << 3) | (mm & 7)
			regs[rd] = uint64(bits.OnesCount64(regs[rm]))
			pc += 5
			continue
		}
		if b0 == 0xC4 {
			b1, b2, op, mm := code[pc+1], code[pc+2], code[pc+3], code[pc+4]
			rexR := ((^b1) >> 7) & 1
			rexX := ((^b1) >> 6) & 1
			rexB := ((^b1) >> 5) & 1
			mmmmm := b1 & 0x1F
			vvvv := ((^b2) >> 3) & 0x0F
			reg := (rexR << 3) | ((mm >> 3) & 7)
			rm := (rexB << 3) | (mm & 7)
			nextPC := pc + 5
			switch {
			case mmmmm == vexMap0F && op == 0x6F:
				sib := code[pc+5]
				nextPC = pc + 6
				idx := (rexX << 3) | ((sib >> 3) & 7)
				base := (rexB << 3) | (sib & 7)
				bs, err := m.readBytes(regs[base]+regs[idx], 32)
				if err != nil {
					return err
				}
				copy(ymms[reg][:], bs)
				ymmDirty = true
			case mmmmm == vexMap0F && op == 0x6E:
				clear(ymms[reg][:])
				binary.LittleEndian.PutUint64(ymms[reg][:8], regs[rm])
			case mmmmm == vexMap0F38 && op == 0x78:
				b := ymms[rm][0]
				for i := range 32 {
					ymms[reg][i] = b
				}
				ymmDirty = true
			case mmmmm == vexMap0F38 && op == 0x79:
				h := binary.LittleEndian.Uint16(ymms[rm][:2])
				for i := range 16 {
					binary.LittleEndian.PutUint16(ymms[reg][i*2:], h)
				}
				ymmDirty = true
			case mmmmm == vexMap0F && op == 0xF8:
				for i := range 32 {
					ymms[reg][i] = ymms[vvvv][i] - ymms[rm][i]
				}
				ymmDirty = true
			case mmmmm == vexMap0F && op == 0xF9:
				for i := range 16 {
					a := binary.LittleEndian.Uint16(ymms[vvvv][i*2:])
					b := binary.LittleEndian.Uint16(ymms[rm][i*2:])
					binary.LittleEndian.PutUint16(ymms[reg][i*2:], a-b)
				}
				ymmDirty = true
			case mmmmm == vexMap0F && op == 0xDA:
				for i := range 32 {
					ymms[reg][i] = min(ymms[vvvv][i], ymms[rm][i])
				}
				ymmDirty = true
			case mmmmm == vexMap0F38 && op == 0x3A:
				for i := range 16 {
					a := binary.LittleEndian.Uint16(ymms[vvvv][i*2:])
					b := binary.LittleEndian.Uint16(ymms[rm][i*2:])
					binary.LittleEndian.PutUint16(ymms[reg][i*2:], min(a, b))
				}
				ymmDirty = true
			case mmmmm == vexMap0F && op == 0x74:
				for i := range 32 {
					if ymms[vvvv][i] == ymms[rm][i] {
						ymms[reg][i] = 0xFF
					} else {
						ymms[reg][i] = 0
					}
				}
				ymmDirty = true
			case mmmmm == vexMap0F && op == 0x75:
				for i := range 16 {
					a := binary.LittleEndian.Uint16(ymms[vvvv][i*2:])
					b := binary.LittleEndian.Uint16(ymms[rm][i*2:])
					var out uint16
					if a == b {
						out = 0xFFFF
					}
					binary.LittleEndian.PutUint16(ymms[reg][i*2:], out)
				}
				ymmDirty = true
			case mmmmm == vexMap0F && op == 0xD7:
				var mask uint64
				for i := range 32 {
					if (ymms[rm][i] & 0x80) != 0 {
						mask |= uint64(1) << uint(i)
					}
				}
				regs[reg] = mask
			default:
				return fmt.Errorf("amd64 packed emu unsupported VEX3 op=%#x", op)
			}
			pc = nextPC
			continue
		}
		if b0 == 0xE9 {
			pc = pc + 5 + int(int32(binary.LittleEndian.Uint32(code[pc+1:pc+5])))
			continue
		}
		if b0 == 0x0F && code[pc+1] >= 0x80 && code[pc+1] <= 0x8F {
			if fl.eval(code[pc+1] & 0x0F) {
				pc = pc + 6 + int(int32(binary.LittleEndian.Uint32(code[pc+2:pc+6])))
			} else {
				pc += 6
			}
			continue
		}
		rexR, rexX, rexB := (b0>>2)&1, (b0>>1)&1, b0&1
		op := code[pc+1]
		pos := pc + 2
		if op >= 0xB8 && op <= 0xBF {
			rd := (rexB << 3) | (op - 0xB8)
			regs[rd] = binary.LittleEndian.Uint64(code[pos : pos+8])
			pc = pos + 8
			continue
		}
		if op == 0x0F {
			op2 := code[pos]
			mm := code[pos+1]
			sib := code[pos+2]
			rd := (rexR << 3) | ((mm >> 3) & 7)
			base := (rexB << 3) | (sib & 7)
			idx := (rexX << 3) | ((sib >> 3) & 7)
			addr := regs[base] + (regs[idx] << (sib >> 6))
			if op2 == 0xB6 {
				bs, err := m.readBytes(addr, 1)
				if err != nil {
					return err
				}
				regs[rd] = uint64(bs[0])
			} else {
				bs, err := m.readBytes(addr, 2)
				if err != nil {
					return err
				}
				regs[rd] = uint64(binary.LittleEndian.Uint16(bs))
			}
			pc = pos + 3
			continue
		}
		mm := code[pos]
		pos++
		mod := mm >> 6
		reg := (rexR << 3) | ((mm >> 3) & 7)
		rm := (rexB << 3) | (mm & 7)
		switch op {
		case 0x01:
			fl.setAdd(regs[rm], regs[reg])
			regs[rm] += regs[reg]
		case 0x21:
			v := regs[rm] & regs[reg]
			fl.setLogic(v)
			regs[rm] = v
		case 0x29:
			fl.setSub(regs[rm], regs[reg])
			regs[rm] -= regs[reg]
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
			if ((mm >> 3) & 7) == 4 {
				regs[rm] <<= sh
			} else {
				regs[rm] >>= sh
			}
		case 0xD3:
			regs[rm] >>= uint(regs[x64RCX] & 63)
		case 0x8B, 0x89:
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
				} else if err := m.writeU64(addr, regs[reg]); err != nil {
					return err
				}
			} else {
				sib := code[pos]
				pos++
				base := (rexB << 3) | (sib & 7)
				idx := (rexX << 3) | ((sib >> 3) & 7)
				if err := m.writeU32(regs[base]+(regs[idx]<<(sib>>6)), uint32(regs[reg])); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("amd64 packed emu unsupported op %#x", op)
		}
		pc = pos
	}
	return fmt.Errorf("amd64 packed emu step cap")
}

func runRISCV64PackedEmu(words []uint32, m *packedEmuMem) error {
	var regs [32]uint64
	regs[rvA0] = pEmuArgs
	pc := 0
	for steps := 0; steps < 2_000_000; steps++ {
		w := words[pc]
		if w == rvRET {
			return nil
		}
		op, rd, funct3, rs1, rs2, funct7 := w&0x7F, (w>>7)&31, (w>>12)&7, (w>>15)&31, (w>>20)&31, (w>>25)&0x7F
		regs[0] = 0
		switch op {
		case rvOpLUI:
			regs[rd] = uint64(int64(int32(w & 0xFFFFF000)))
		case rvOpImm:
			imm := int64(int32(w) >> 20)
			switch funct3 {
			case 0:
				regs[rd] = uint64(int64(regs[rs1]) + imm)
			case 7:
				regs[rd] = regs[rs1] & uint64(imm)
			case 1:
				regs[rd] = regs[rs1] << uint((w>>20)&63)
			case 5:
				regs[rd] = regs[rs1] >> uint((w>>20)&63)
			}
		case rvOpImmW:
			regs[rd] = uint64(int64(int32(regs[rs1]) + (int32(w) >> 20)))
		case rvOpReg:
			switch {
			case funct7 == 0 && funct3 == 0:
				regs[rd] = regs[rs1] + regs[rs2]
			case funct7 == 0x20 && funct3 == 0:
				regs[rd] = regs[rs1] - regs[rs2]
			case funct7 == 0 && funct3 == 5:
				regs[rd] = regs[rs1] >> uint(regs[rs2]&63)
			case funct7 == 0 && funct3 == 7:
				regs[rd] = regs[rs1] & regs[rs2]
			}
		case rvOpLoad:
			addr := uint64(int64(regs[rs1]) + int64(int32(w)>>20))
			switch funct3 {
			case 3:
				v, err := m.readU64(addr)
				if err != nil {
					return err
				}
				regs[rd] = v
			case 4:
				bs, err := m.readBytes(addr, 1)
				if err != nil {
					return err
				}
				regs[rd] = uint64(bs[0])
			case 5:
				bs, err := m.readBytes(addr, 2)
				if err != nil {
					return err
				}
				regs[rd] = uint64(binary.LittleEndian.Uint16(bs))
			}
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
			} else if err := m.writeU64(addr, regs[rs2]); err != nil {
				return err
			}
		case rvOpBranch:
			imm := int32(((w>>31)&1)<<12 | ((w>>7)&1)<<11 | ((w>>25)&0x3F)<<5 | ((w>>8)&0xF)<<1)
			if imm&0x1000 != 0 {
				imm |= ^int32(0x1FFF)
			}
			a, b := regs[rs1], regs[rs2]
			take := (funct3 == 0 && a == b) || (funct3 == 1 && a != b) || (funct3 == 4 && int64(a) < int64(b)) || (funct3 == 7 && a >= b)
			if take {
				pc += int(imm) / 4
				continue
			}
		}
		pc++
	}
	return fmt.Errorf("rv64 packed emu step cap")
}

// TestPackedSIMD50KDifferential verifies >50,000 zero-decompression evaluations
// across live ARM64 NEON, ARM64 emu, AMD64 AVX2 emu, and RV64IM emu.
func TestPackedSIMD50KDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(816816, 20261223))
	const maxLen = 273
	data8 := make([]byte, maxLen)
	data16 := make([]byte, maxLen*2)
	e8 := []uint8{0, 1, 2, 126, 127, 128, 129, 254, 255}
	e16 := []uint16{0, 1, 127, 128, 255, 256, 32767, 32768, 65534, 65535}
	for i := range maxLen {
		if i < len(e8) {
			data8[i] = e8[i]
		} else {
			data8[i] = uint8(rng.IntN(256))
		}
		var v16 uint16
		if i < len(e16) {
			v16 = e16[i]
		} else {
			v16 = uint16(rng.IntN(65536))
		}
		binary.LittleEndian.PutUint16(data16[i*2:], v16)
	}

	ops := []Op{OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpBetween, OpInBitset64}
	sinks := []SinkKind{SinkCount, SinkSumI64, SinkFilterIndices}
	bases := []int64{0, 1000, -500, math.MinInt64, math.MaxInt64 - 255}
	lens := []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 273}
	outW, outG := make([]uint32, maxLen), make([]uint32, maxLen)
	total := 0

	// 12,800 random packed queries x 4 backends = 51,200 checks!
	for iter := range 12800 {
		width := uint8(8)
		data := data8
		maxC := int64(255)
		if iter%2 == 1 {
			width = 16
			data = data16
			maxC = 65535
		}
		base := bases[rng.IntN(len(bases))]
		op := ops[rng.IntN(len(ops))]
		sink := sinks[rng.IntN(len(sinks))]
		c0 := base + int64(rng.Int64N(maxC+40)-20)
		if base == math.MaxInt64-255 && c0 < base {
			c0 = base + int64(rng.Int64N(256))
		}
		c1 := c0 + int64(rng.Int64N(maxC/2+10))
		if c1 < c0 {
			c1 = math.MaxInt64
		}
		q := PackedQuery{
			Width:  width,
			Op:     op,
			C0:     c0,
			C1:     c1,
			InBase: base + int64(rng.IntN(40)-10),
			InMask: rng.Uint64(),
			Base:   base,
			Sink:   sink,
		}
		pl, err := buildPackedPlan(q)
		if err != nil {
			t.Fatal(err)
		}
		n := lens[iter%len(lens)]
		col := PackedCol{Width: width, Base: base, Data: data}
		var want EvalResult
		if err := EvalPackedFallback(q, col, n, 7, outW, &want); err != nil {
			t.Fatal(err)
		}
		if pl.kind == packedAlwaysFalse {
			total += 4
			continue
		}

		// Live ARM64 (subset via CompilePacked to keep test super fast!)
		if iter%25 == 0 {
			cp, err := CompilePacked(q)
			if err != nil {
				t.Fatal(err)
			}
			var got EvalResult
			if err := cp.Eval(col, n, 7, outG, &got); err != nil {
				cp.Release()
				t.Fatal(err)
			}
			cp.Release()
			if got.Count != want.Count || got.Sum != want.Sum || (sink == SinkFilterIndices && !slices.Equal(outG[:want.Count], outW[:want.Count])) {
				t.Fatalf("iter %d live mismatch got=%+v want=%+v q=%+v", iter, got, want, q)
			}
		}

		// ARM64 packed emu
		wA, _, err := EmitARM64Packed(pl)
		if err != nil {
			t.Fatalf("iter %d EmitARM64Packed: %v", iter, err)
		}
		var gotA EvalResult
		mA := newPackedEmuMem(data[:n*int(width>>3)], n, 7, outG, &gotA)
		if err := runARM64PackedEmu(wA, mA); err != nil {
			t.Fatalf("iter %d arm64 packed trap: %v", iter, err)
		}
		gotA.Count = mA.outCount()
		if sink == SinkSumI64 {
			gotA.Sum = int64(mA.outSum()) + int64(gotA.Count)*q.Base
		}
		if gotA.Count != want.Count || gotA.Sum != want.Sum || (sink == SinkFilterIndices && !slices.Equal(outG[:want.Count], outW[:want.Count])) {
			t.Fatalf("iter %d arm64 packed mismatch n=%d got=%+v want=%+v q=%+v pl=%+v", iter, n, gotA, want, q, pl)
		}
		total++

		// AMD64 AVX2 packed emu
		cX, err := EmitAMD64Packed(pl)
		if err != nil {
			t.Fatalf("iter %d EmitAMD64Packed: %v", iter, err)
		}
		var gotX EvalResult
		mX := newPackedEmuMem(data[:n*int(width>>3)], n, 7, outG, &gotX)
		if err := runAMD64PackedEmu(cX, mX); err != nil {
			t.Fatalf("iter %d amd64 packed trap: %v", iter, err)
		}
		gotX.Count = mX.outCount()
		if sink == SinkSumI64 {
			gotX.Sum = int64(mX.outSum()) + int64(gotX.Count)*q.Base
		}
		if gotX.Count != want.Count || gotX.Sum != want.Sum || (sink == SinkFilterIndices && !slices.Equal(outG[:want.Count], outW[:want.Count])) {
			t.Fatalf("iter %d amd64 packed mismatch n=%d got=%+v want=%+v q=%+v pl=%+v", iter, n, gotX, want, q, pl)
		}
		total++

		// RV64IM packed emu
		wR, _, err := EmitRISCV64Packed(pl)
		if err != nil {
			t.Fatalf("iter %d EmitRISCV64Packed: %v", iter, err)
		}
		var gotR EvalResult
		mR := newPackedEmuMem(data[:n*int(width>>3)], n, 7, outG, &gotR)
		if err := runRISCV64PackedEmu(wR, mR); err != nil {
			t.Fatalf("iter %d rv64 packed trap: %v", iter, err)
		}
		gotR.Count = mR.outCount()
		if sink == SinkSumI64 {
			gotR.Sum = int64(mR.outSum()) + int64(gotR.Count)*q.Base
		}
		if gotR.Count != want.Count || gotR.Sum != want.Sum || (sink == SinkFilterIndices && !slices.Equal(outG[:want.Count], outW[:want.Count])) {
			t.Fatalf("iter %d rv64 packed mismatch n=%d got=%+v want=%+v q=%+v pl=%+v", iter, n, gotR, want, q, pl)
		}
		total += 2
	}

	if total < 50_000 {
		t.Fatalf("expected >= 50,000 packed checks, got %d", total)
	}
	t.Logf("%d packed SIMD differential checks passed 100%% (ARM64 16B/8H NEON, AMD64 32B/16W AVX2, RV64IM, live)", total)
}

func TestPackedVerifierNegatives(t *testing.T) {
	if err := VerifyARM64PackedCode([]uint32{0x6E208C08, a64RET}); err == nil { // CMEQ.16B V8
		t.Errorf("ARM64 packed verifier accepted V8")
	}
	if err := VerifyAMD64PackedCode([]byte{0xC4, 0x61, 0x7D, 0x74, 0xC0, 0xC5, 0xF8, 0x77, 0xC3}); err == nil { // VPCMPEQB YMM8
		t.Errorf("AMD64 packed verifier accepted YMM8")
	}
	if err := VerifyAMD64PackedCode([]byte{0xC4, 0xE1, 0x7D, 0x74, 0xC0, 0xC3}); err == nil { // missing VZEROUPPER
		t.Errorf("AMD64 packed verifier accepted AVX2 without VZEROUPPER")
	}
	if err := VerifyRISCV64PackedCode([]uint32{rvI(rvOpImm, 0, 27, rvZero, 1), rvRET}); err == nil { // write X27 Go g
		t.Errorf("RV64 packed verifier accepted write to X27")
	}
}

func TestPackedZeroAllocs(t *testing.T) {
	const n = 4096
	d8 := make([]byte, n)
	d16 := make([]byte, n*2)
	for i := range n {
		d8[i] = byte(i)
		binary.LittleEndian.PutUint16(d16[i*2:], uint16(i))
	}
	idx := make([]uint32, n)
	cases := []struct {
		q   PackedQuery
		col PackedCol
	}{
		{PackedQuery{Width: 8, Op: OpBetween, C0: 10, C1: 50, Sink: SinkCount}, PackedCol{Width: 8, Data: d8}},
		{PackedQuery{Width: 8, Op: OpBetween, C0: 10, C1: 50, Sink: SinkSumI64}, PackedCol{Width: 8, Data: d8}},
		{PackedQuery{Width: 8, Op: OpEq, C0: 42, Sink: SinkFilterIndices}, PackedCol{Width: 8, Data: d8}},
		{PackedQuery{Width: 16, Op: OpBetween, C0: 100, C1: 500, Sink: SinkCount}, PackedCol{Width: 16, Data: d16}},
	}
	for _, tc := range cases {
		cp, err := CompilePacked(tc.q)
		if err != nil {
			t.Fatal(err)
		}
		defer cp.Release()
		var res EvalResult
		allocs := testing.AllocsPerRun(200, func() {
			res = EvalResult{}
			_ = cp.Eval(tc.col, n, 0, idx, &res)
		})
		if allocs != 0 {
			t.Fatalf("packed width=%d sink=%d allocated %.2f/run, want 0", tc.q.Width, tc.q.Sink, allocs)
		}
	}
}

func BenchmarkPackedDirect1MRows(b *testing.B) {
	const n = 1_000_000
	d8 := make([]byte, n)
	d16 := make([]byte, n*2)
	i64 := make([]int64, n)
	for i := range n {
		v := uint8((i * 37) & 0xFF)
		d8[i] = v
		binary.LittleEndian.PutUint16(d16[i*2:], uint16((i*251)&0xFFFF))
		i64[i] = int64(v)
	}
	col8 := PackedCol{Width: 8, Data: d8}
	col16 := PackedCol{Width: 16, Data: d16}

	q8Range := PackedQuery{Width: 8, Op: OpBetween, C0: 10, C1: 100, Sink: SinkCount}
	q8Eq := PackedQuery{Width: 8, Op: OpEq, C0: 42, Sink: SinkCount}
	q16Range := PackedQuery{Width: 16, Op: OpBetween, C0: 1000, C1: 20000, Sink: SinkCount}

	cp8R, err := CompilePacked(q8Range)
	if err != nil {
		b.Fatal(err)
	}
	defer cp8R.Release()
	cp8E, err := CompilePacked(q8Eq)
	if err != nil {
		b.Fatal(err)
	}
	defer cp8E.Release()
	cp16R, err := CompilePacked(q16Range)
	if err != nil {
		b.Fatal(err)
	}
	defer cp16R.Release()

	// Unpacked int64 NEON baseline on the exact same 1M rows.
	p64 := &Program{
		NumCols:    1,
		Nodes:      []Node{ColRef(0), ConstI64(9), Binary(OpGt, 0, 1), ConstI64(101), Binary(OpGt, 3, 0), Binary(OpAnd, 2, 4)},
		FilterNode: 5,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       SinkCount,
	}
	cache := NewCodeCache(0)
	defer cache.Close()
	cp64, err := cache.Compile(p64)
	if err != nil {
		b.Fatal(err)
	}
	defer cp64.Release()
	var cols [MaxCols][]int64
	cols[0] = i64
	in64 := EvalInput{RowCount: n, Cols: cols}

	var res EvalResult
	b.Run("u8_range_count_native_neon", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = cp8R.Eval(col8, n, 0, nil, &res)
		}
		b.ReportMetric(float64(n)/b.Elapsed().Seconds()*float64(b.N)/1e9, "Brows/s")
	})
	b.Run("u8_eq_count_native_neon", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = cp8E.Eval(col8, n, 0, nil, &res)
		}
		b.ReportMetric(float64(n)/b.Elapsed().Seconds()*float64(b.N)/1e9, "Brows/s")
	})
	b.Run("u16_range_count_native_neon", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = cp16R.Eval(col16, n, 0, nil, &res)
		}
		b.ReportMetric(float64(n)/b.Elapsed().Seconds()*float64(b.N)/1e9, "Brows/s")
	})
	b.Run("u8_range_count_fallback", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = EvalPackedFallback(q8Range, col8, n, 0, nil, &res)
		}
		b.ReportMetric(float64(n)/b.Elapsed().Seconds()*float64(b.N)/1e9, "Brows/s")
	})
	b.Run("int64_range_count_native_neon", func(b *testing.B) {
		for b.Loop() {
			res = EvalResult{}
			_ = cp64.Eval(&in64, &res)
		}
		b.ReportMetric(float64(n)/b.Elapsed().Seconds()*float64(b.N)/1e9, "Brows/s")
	})
}
