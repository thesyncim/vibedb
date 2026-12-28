package exprjit

import (
	"fmt"
	"math"
	"math/bits"
	"testing"
)

type a64Flags struct{ n, z, c, v bool }

func (fl *a64Flags) setSub(a, b uint64) {
	r := a - b
	fl.n = int64(r) < 0
	fl.z = r == 0
	fl.c = a >= b
	fl.v = (int64(a^b) < 0) && (int64(a^r) < 0)
}

func (fl a64Flags) eval(cond uint32) bool {
	switch cond {
	case 0: // EQ
		return fl.z
	case 1: // NE
		return !fl.z
	case 2: // CS/HS
		return fl.c
	case 3: // CC/LO
		return !fl.c
	case 4: // MI
		return fl.n
	case 5: // PL
		return !fl.n
	case 6: // VS
		return fl.v
	case 7: // VC
		return !fl.v
	case 8: // HI
		return fl.c && !fl.z
	case 9: // LS
		return !fl.c || fl.z
	case 10: // GE
		return fl.n == fl.v
	case 11: // LT
		return fl.n != fl.v
	case 12: // GT
		return !fl.z && fl.n == fl.v
	case 13: // LE
		return fl.z || fl.n != fl.v
	case 14, 15: // AL/NV
		return true
	}
	panic(fmt.Sprintf("unsupported ARM64 cond %#x", cond))
}

func runARM64Emu(words []uint32, m *emuMem) error {
	var x [32]uint64
	var v [32][2]uint64 // 128-bit NEON regs (two 64-bit lanes)
	x[a64Args] = emuArgsBase
	var fl a64Flags
	pc := 0
	steps := 0
	const maxSteps = 2_000_000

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
			return fmt.Errorf("sandbox trap: ARM64 write to forbidden X%d at pc=%d", r, pc)
		}
		x[r] = val
		return nil
	}
	checkV := func(r uint32) error {
		if r > 7 {
			return fmt.Errorf("sandbox trap: ARM64 touched forbidden V%d at pc=%d", r, pc)
		}
		return nil
	}

	for {
		if steps++; steps > maxSteps {
			return fmt.Errorf("arm64 emulator step cap exceeded")
		}
		if pc < 0 || pc >= len(words) {
			return fmt.Errorf("arm64 pc out of bounds: %d", pc)
		}
		w := words[pc]
		if w == a64RET {
			return nil
		}
		rd := w & 31
		rn := (w >> 5) & 31
		rm := (w >> 16) & 31

		switch {
		case (w & 0xFF800000) == 0xD2800000: // MOVZ
			imm16 := uint64((w >> 5) & 0xFFFF)
			hw := ((w >> 21) & 3) * 16
			if err := setX(rd, imm16<<hw); err != nil {
				return err
			}
		case (w & 0xFF800000) == 0xF2800000: // MOVK
			imm16 := uint64((w >> 5) & 0xFFFF)
			hw := ((w >> 21) & 3) * 16
			cur := getX(rd) &^ (uint64(0xFFFF) << hw)
			if err := setX(rd, cur|(imm16<<hw)); err != nil {
				return err
			}
		case (w & 0xFF800000) == 0x92800000: // MOVN
			imm16 := uint64((w >> 5) & 0xFFFF)
			hw := ((w >> 21) & 3) * 16
			if err := setX(rd, ^(imm16 << hw)); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0x91000000: // ADD imm12
			imm := uint64((w >> 10) & 0xFFF)
			if err := setX(rd, getX(rn)+imm); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xD1000000: // SUB imm12
			imm := uint64((w >> 10) & 0xFFF)
			if err := setX(rd, getX(rn)-imm); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xF1000000: // SUBS XZR, Xn, #imm12
			imm := uint64((w >> 10) & 0xFFF)
			fl.setSub(getX(rn), imm)
		case (w & 0xFFE00000) == 0x8B000000: // ADD Xd, Xn, Xm, LSL #imm6
			sh := (w >> 10) & 63
			if err := setX(rd, getX(rn)+(getX(rm)<<sh)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0xCB000000: // SUB
			if err := setX(rd, getX(rn)-getX(rm)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0x8A000000: // AND
			if err := setX(rd, getX(rn)&getX(rm)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0x8A200000: // BIC
			if err := setX(rd, getX(rn)&^getX(rm)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0xAA000000: // ORR
			if err := setX(rd, getX(rn)|getX(rm)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0xCA000000: // EOR
			if err := setX(rd, getX(rn)^getX(rm)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0x9B007C00: // MUL
			if err := setX(rd, uint64(int64(getX(rn))*int64(getX(rm)))); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0x9B407C00: // SMULH
			a, b := int64(getX(rn)), int64(getX(rm))
			hi, _ := bits.Mul64(uint64(a), uint64(b))
			if a < 0 {
				hi -= uint64(b)
			}
			if b < 0 {
				hi -= uint64(a)
			}
			if err := setX(rd, hi); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0xEB000000: // SUBS XZR, Xn, Xm
			fl.setSub(getX(rn), getX(rm))
		case (w & 0xFFE00C10) == 0xFA400000: // CCMP Xn, Xm, #nzcv, cond
			cond := (w >> 12) & 15
			nzcv := w & 15
			if fl.eval(cond) {
				fl.setSub(getX(rn), getX(rm))
			} else {
				fl.n = (nzcv & 8) != 0
				fl.z = (nzcv & 4) != 0
				fl.c = (nzcv & 2) != 0
				fl.v = (nzcv & 1) != 0
			}
		case (w & 0xFFE00C10) == 0xFA400800: // CCMP Xn, #imm5, #nzcv, cond
			cond := (w >> 12) & 15
			nzcv := w & 15
			imm5 := uint64((w >> 16) & 31)
			if fl.eval(cond) {
				fl.setSub(getX(rn), imm5)
			} else {
				fl.n = (nzcv & 8) != 0
				fl.z = (nzcv & 4) != 0
				fl.c = (nzcv & 2) != 0
				fl.v = (nzcv & 1) != 0
			}
		case (w & 0xFFE0FC00) == 0x9AC02000: // LSLV
			if err := setX(rd, getX(rn)<<(getX(rm)&63)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0x9AC02400: // LSRV
			if err := setX(rd, getX(rn)>>(getX(rm)&63)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0x9AC02800: // ASRV
			if err := setX(rd, uint64(int64(getX(rn))>>(getX(rm)&63))); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xD3400000: // UBFM (LSR/UBFX)
			immr := (w >> 16) & 63
			imms := (w >> 10) & 63
			src := getX(rn)
			var out uint64
			if imms >= immr {
				width := imms - immr + 1
				mask := ^uint64(0)
				if width < 64 {
					mask = (uint64(1) << width) - 1
				}
				out = (src >> immr) & mask
			} else {
				// ARM64 UBFM wrap (used for LSL imm): dst[(64-immr) .. (64-immr+imms)] = src[0 .. imms].
				width := imms + 1
				srcMask := ^uint64(0)
				if width < 64 {
					srcMask = (uint64(1) << width) - 1
				}
				out = (src & srcMask) << (64 - immr)
			}
			if err := setX(rd, out); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0x93400000: // SBFM (ASR imm)
			immr := (w >> 16) & 63
			imms := (w >> 10) & 63
			if imms != 63 {
				return fmt.Errorf("unsupported SBFM immr=%d imms=%d", immr, imms)
			}
			if err := setX(rd, uint64(int64(getX(rn))>>immr)); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xB3400000: // BFM (BFI 1-bit)
			immr := (w >> 16) & 63
			imms := (w >> 10) & 63
			lsb := (64 - immr) & 63
			width := imms + 1
			mask := ((uint64(1) << width) - 1) << lsb
			val := (getX(rn) << lsb) & mask
			cur := getX(rd) &^ mask
			if err := setX(rd, cur|val); err != nil {
				return err
			}
		case (w & 0xFFE00C00) == 0x9A800000: // CSEL
			cond := (w >> 12) & 15
			val := getX(rm)
			if fl.eval(cond) {
				val = getX(rn)
			}
			if err := setX(rd, val); err != nil {
				return err
			}
		case (w & 0xFFE00C00) == 0x9A800400: // CSINC
			cond := (w >> 12) & 15
			val := getX(rm) + 1
			if fl.eval(cond) {
				val = getX(rn)
			}
			if err := setX(rd, val); err != nil {
				return err
			}
		case (w & 0xFFE00C00) == 0xDA800400: // CSNEG
			cond := (w >> 12) & 15
			val := 0 - getX(rm)
			if fl.eval(cond) {
				val = getX(rn)
			}
			if err := setX(rd, val); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xF9400000: // LDR Xt, [Xn, #uimm*8]
			off := uint64(((w >> 10) & 0xFFF) << 3)
			val, err := m.readU64(getX(rn) + off)
			if err != nil {
				return err
			}
			if err := setX(rd, val); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xA9400000: // LDP Xt1, Xt2, [Xn, #imm7*8]
			imm7 := int64(int32((w>>15)&0x7F)<<25>>25) * 8
			base := uint64(int64(getX(rn)) + imm7)
			v1, err := m.readU64(base)
			if err != nil {
				return err
			}
			v2, err := m.readU64(base + 8)
			if err != nil {
				return err
			}
			rt2 := (w >> 10) & 31
			if err := setX(rd, v1); err != nil {
				return err
			}
			if err := setX(rt2, v2); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xF9000000: // STR Xt, [Xn, #uimm*8]
			off := uint64(((w >> 10) & 0xFFF) << 3)
			if err := m.writeU64(getX(rn)+off, getX(rd)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0xF8607800: // LDR Xt, [Xn, Xm, LSL #3]
			val, err := m.readU64(getX(rn) + (getX(rm) << 3))
			if err != nil {
				return err
			}
			if err := setX(rd, val); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0xF8207800: // STR Xt, [Xn, Xm, LSL #3]
			if err := m.writeU64(getX(rn)+(getX(rm)<<3), getX(rd)); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0xB8207800: // STR Wt, [Xn, Xm, LSL #2]
			if err := m.writeU32(getX(rn)+(getX(rm)<<2), uint32(getX(rd))); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0x3DC00000: // LDR Qd, [Xn, #uimm*16]
			if err := checkV(rd); err != nil {
				return err
			}
			off := uint64(((w >> 10) & 0xFFF) << 4)
			addr := getX(rn) + off
			lo, err := m.readU64(addr)
			if err != nil {
				return err
			}
			hi, err := m.readU64(addr + 8)
			if err != nil {
				return err
			}
			v[rd][0], v[rd][1] = lo, hi
		case (w & 0xFFFFFC00) == 0x9E660000: // FMOV Xd, Dn
			if err := checkV(rn); err != nil {
				return err
			}
			if err := setX(rd, v[rn][0]); err != nil {
				return err
			}
		case (w & 0xFFFFFC00) == 0x9E670000: // FMOV Dd, Xn
			if err := checkV(rd); err != nil {
				return err
			}
			v[rd][0] = getX(rn)
		case (w & 0xFFFFFC00) == 0x9E620000: // SCVTF Dd, Xn
			if err := checkV(rd); err != nil {
				return err
			}
			v[rd][0] = math.Float64bits(float64(int64(getX(rn))))
		case (w & 0xFFE0FC00) == 0x1E602800: // FADD D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = math.Float64bits(math.Float64frombits(v[rn][0]) + math.Float64frombits(v[rm][0]))
		case (w & 0xFFE0FC00) == 0x1E603800: // FSUB D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = math.Float64bits(math.Float64frombits(v[rn][0]) - math.Float64frombits(v[rm][0]))
		case (w & 0xFFE0FC00) == 0x1E600800: // FMUL D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = math.Float64bits(math.Float64frombits(v[rn][0]) * math.Float64frombits(v[rm][0]))
		case (w & 0xFFE0FC00) == 0x1E601800: // FDIV D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = math.Float64bits(math.Float64frombits(v[rn][0]) / math.Float64frombits(v[rm][0]))
		case (w & 0xFFFFFC00) == 0x1E614000: // FNEG D
			if err := checkV(rd | rn); err != nil {
				return err
			}
			v[rd][0] = v[rn][0] ^ (uint64(1) << 63)
		case (w & 0xFFFFFC00) == 0x1E60C000: // FABS D
			if err := checkV(rd | rn); err != nil {
				return err
			}
			v[rd][0] = v[rn][0] &^ (uint64(1) << 63)
		case (w & 0xFFFFFC00) == 0x1E61C000: // FSQRT D
			if err := checkV(rd | rn); err != nil {
				return err
			}
			v[rd][0] = math.Float64bits(math.Sqrt(math.Float64frombits(v[rn][0])))
		case (w & 0xFFFFFC00) == 0x9E780000: // FCVTZS Xd, Dn
			if err := checkV(rn); err != nil {
				return err
			}
			x[rd] = uint64(F64ToI64Trunc(math.Float64frombits(v[rn][0])))
		case (w & 0xFFE0FC1F) == 0x1E602000: // FCMP Dn, Dm
			if err := checkV(rn | rm); err != nil {
				return err
			}
			a, b := math.Float64frombits(v[rn][0]), math.Float64frombits(v[rm][0])
			switch {
			case math.IsNaN(a) || math.IsNaN(b):
				fl = a64Flags{n: false, z: false, c: true, v: true}
			case a == b:
				fl = a64Flags{n: false, z: true, c: true, v: false}
			case a < b:
				fl = a64Flags{n: true, z: false, c: false, v: false}
			default:
				fl = a64Flags{n: false, z: false, c: true, v: false}
			}
		case (w & 0xFFE0FC00) == 0x4E60D400: // FADD.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				v[rd][l] = math.Float64bits(math.Float64frombits(v[rn][l]) + math.Float64frombits(v[rm][l]))
			}
		case (w & 0xFFE0FC00) == 0x4EE0D400: // FSUB.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				v[rd][l] = math.Float64bits(math.Float64frombits(v[rn][l]) - math.Float64frombits(v[rm][l]))
			}
		case (w & 0xFFE0FC00) == 0x6E60DC00: // FMUL.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				v[rd][l] = math.Float64bits(math.Float64frombits(v[rn][l]) * math.Float64frombits(v[rm][l]))
			}
		case (w & 0xFFE0FC00) == 0x6E60FC00: // FDIV.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				v[rd][l] = math.Float64bits(math.Float64frombits(v[rn][l]) / math.Float64frombits(v[rm][l]))
			}
		case (w & 0xFFC00000) == 0x3D800000: // STR Qd, [Xn, #uimm*16]
			if err := checkV(rd); err != nil {
				return err
			}
			off := uint64((w>>10)&0xFFF) << 4
			addr := getX(rn) + off
			if err := m.writeU64(addr, v[rd][0]); err != nil {
				return err
			}
			if err := m.writeU64(addr+8, v[rd][1]); err != nil {
				return err
			}
		case (w & 0xFFFFFC00) == 0x6EE1F800: // FSQRT.2D
			if err := checkV(rd | rn); err != nil {
				return err
			}
			for l := range 2 {
				v[rd][l] = math.Float64bits(math.Sqrt(math.Float64frombits(v[rn][l])))
			}
		case (w & 0xFFFFFC00) == 0x6EE0F800: // FNEG.2D
			if err := checkV(rd | rn); err != nil {
				return err
			}
			for l := range 2 {
				v[rd][l] = v[rn][l] ^ (uint64(1) << 63)
			}
		case (w & 0xFFFFFC00) == 0x4EE0F800: // FABS.2D
			if err := checkV(rd | rn); err != nil {
				return err
			}
			for l := range 2 {
				v[rd][l] = v[rn][l] &^ (uint64(1) << 63)
			}
		case (w & 0xFFE0FC00) == 0x4E60E400: // FCMEQ.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				if math.Float64frombits(v[rn][l]) == math.Float64frombits(v[rm][l]) {
					v[rd][l] = ^uint64(0)
				} else {
					v[rd][l] = 0
				}
			}
		case (w & 0xFFE0FC00) == 0x6EE0E400: // FCMGT.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				if math.Float64frombits(v[rn][l]) > math.Float64frombits(v[rm][l]) {
					v[rd][l] = ^uint64(0)
				} else {
					v[rd][l] = 0
				}
			}
		case (w & 0xFFE0FC00) == 0x6E60E400: // FCMGE.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				if math.Float64frombits(v[rn][l]) >= math.Float64frombits(v[rm][l]) {
					v[rd][l] = ^uint64(0)
				} else {
					v[rd][l] = 0
				}
			}
		case (w & 0xFFE0FC00) == 0x4EE08400: // ADD.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = v[rn][0] + v[rm][0]
			v[rd][1] = v[rn][1] + v[rm][1]
		case (w & 0xFFE0FC00) == 0x6EE08400: // SUB.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = v[rn][0] - v[rm][0]
			v[rd][1] = v[rn][1] - v[rm][1]
		case (w & 0xFFE0FC00) == 0x6EE08C00: // CMEQ.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				if v[rn][l] == v[rm][l] {
					v[rd][l] = ^uint64(0)
				} else {
					v[rd][l] = 0
				}
			}
		case (w & 0xFFE0FC00) == 0x4EE03400: // CMGT.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				if int64(v[rn][l]) > int64(v[rm][l]) {
					v[rd][l] = ^uint64(0)
				} else {
					v[rd][l] = 0
				}
			}
		case (w & 0xFFE0FC00) == 0x4EE03C00: // CMGE.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				if int64(v[rn][l]) >= int64(v[rm][l]) {
					v[rd][l] = ^uint64(0)
				} else {
					v[rd][l] = 0
				}
			}
		case (w & 0xFFE0FC00) == 0x6EE03C00: // CMHS.2D
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			for l := range 2 {
				if v[rn][l] >= v[rm][l] {
					v[rd][l] = ^uint64(0)
				} else {
					v[rd][l] = 0
				}
			}
		case (w & 0xFFFFFC00) == 0x6E205800: // NOT.16B
			if err := checkV(rd | rn); err != nil {
				return err
			}
			v[rd][0] = ^v[rn][0]
			v[rd][1] = ^v[rn][1]
		case (w & 0xFFFFFC00) == 0x6EE0B800: // NEG.2D
			if err := checkV(rd | rn); err != nil {
				return err
			}
			v[rd][0] = uint64(-int64(v[rn][0]))
			v[rd][1] = uint64(-int64(v[rn][1]))
		case (w & 0xFFFFFC00) == 0x4EE0B800: // ABS.2D
			if err := checkV(rd | rn); err != nil {
				return err
			}
			for l := range 2 {
				sv := int64(v[rn][l])
				if sv < 0 {
					sv = -sv
				}
				v[rd][l] = uint64(sv)
			}
		case (w & 0xFFE0FC00) == 0x4E201C00: // AND.16B
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = v[rn][0] & v[rm][0]
			v[rd][1] = v[rn][1] & v[rm][1]
		case (w & 0xFFE0FC00) == 0x4EA01C00: // ORR.16B
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = v[rn][0] | v[rm][0]
			v[rd][1] = v[rn][1] | v[rm][1]
		case (w & 0xFFE0FC00) == 0x6E201C00: // EOR.16B
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = v[rn][0] ^ v[rm][0]
			v[rd][1] = v[rn][1] ^ v[rm][1]
		case (w & 0xFFE0FC00) == 0x6E601C00: // BSL.16B
			if err := checkV(rd | rn | rm); err != nil {
				return err
			}
			v[rd][0] = (v[rd][0] & v[rn][0]) | (^v[rd][0] & v[rm][0])
			v[rd][1] = (v[rd][1] & v[rn][1]) | (^v[rd][1] & v[rm][1])
		case (w & 0xFFFFFC00) == 0x4E080C00: // DUP Vd.2D, Xn
			if err := checkV(rd); err != nil {
				return err
			}
			val := getX(rn)
			v[rd][0], v[rd][1] = val, val
		case (w & 0xFFFFFC00) == 0x4E083C00: // UMOV Xd, Vn.D[0]
			if err := checkV(rn); err != nil {
				return err
			}
			if err := setX(rd, v[rn][0]); err != nil {
				return err
			}
		case (w & 0xFFFFFC00) == 0x4E183C00: // UMOV Xd, Vn.D[1]
			if err := checkV(rn); err != nil {
				return err
			}
			if err := setX(rd, v[rn][1]); err != nil {
				return err
			}
		case (w & 0xFC000000) == 0x14000000: // B
			imm := int32(w<<6) >> 6
			pc += int(imm)
			continue
		case (w & 0xFF000010) == 0x54000000: // B.cond
			imm := int32(w<<8) >> 13
			if fl.eval(w & 15) {
				pc += int(imm)
				continue
			}
		case (w & 0xFF000000) == 0xB4000000: // CBZ
			imm := int32(w<<8) >> 13
			if getX(rd) == 0 {
				pc += int(imm)
				continue
			}
		case (w & 0xFF000000) == 0xB5000000: // CBNZ
			imm := int32(w<<8) >> 13
			if getX(rd) != 0 {
				pc += int(imm)
				continue
			}
		default:
			return fmt.Errorf("arm64 unsupported instruction %#08x at pc=%d", w, pc)
		}
		pc++
	}
}

func TestARM64EmulatorSmoke(t *testing.T) {
	cols := [MaxCols][]int64{}
	cols[0] = []int64{math.MinInt64, -1, 0, 1, 7, 10, 42, math.MaxInt64, 99}
	p := &Program{
		NumCols:    1,
		Nodes:      []Node{{Op: OpColRef, Col: 0}, {Op: OpConstI64, Imm: 5}, {Op: OpGt, A: 0, B: 1}},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       SinkSumI64,
	}
	vp, err := VerifyIR(p)
	if err != nil {
		t.Fatal(err)
	}
	wScalar, _, err := vp.EmitARM64()
	if err != nil {
		t.Fatal(err)
	}
	wNoNull, _, err := vp.EmitARM64NoNull()
	if err != nil {
		t.Fatal(err)
	}
	wNeon, _, err := vp.EmitARM64NEON()
	if err != nil {
		t.Fatal(err)
	}
	in := EvalInput{RowCount: len(cols[0]), Cols: cols}
	var want EvalResult
	if err := EvalInterpreted(p, &in, &want); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		w    []uint32
	}{{"scalar", wScalar}, {"nonull", wNoNull}, {"neon", wNeon}} {
		var got EvalResult
		mem := newEmuMem(p, &in, &got)
		if err := runARM64Emu(tc.w, mem); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		mem.syncResult(&got)
		if got != want {
			t.Fatalf("%s: got %+v want %+v", tc.name, got, want)
		}
	}
}
