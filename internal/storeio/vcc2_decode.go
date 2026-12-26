package storeio

import "encoding/binary"

// --- Zero-Alloc Warm Decoders ------------------------------------------------

// DecodeInt64ColumnInto decodes column col (and only its MST ancestors) into
// dst, reusing sc for 0 B/op, 0 allocs/op warm.
func (v *VCC2View) DecodeInt64ColumnInto(col int, dst []int64, sc *VCC2DecodeScratch) ([]int64, error) {
	if col < 0 || col >= v.colCount || v.cols[col].kind != VCC2Int64 {
		return dst[:0], ErrVCC2Corrupt
	}
	if cap(dst) < v.rows {
		dst = make([]int64, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	if v.rows == 0 {
		return dst, nil
	}
	if sc == nil {
		var local VCC2DecodeScratch
		sc = &local
	}
	clear(sc.seen[:v.colCount])
	return v.decodeIntColRecursive(col, dst, sc)
}

func (v *VCC2View) decodeIntColRecursive(col int, dst []int64, sc *VCC2DecodeScratch) ([]int64, error) {
	cm := &v.cols[col]
	switch cm.enc {
	case VCCEncIntConst:
		base := cm.baseInt
		for i := range v.rows {
			dst[i] = base
		}
		return dst, nil
	case VCCEncIntFOR:
		unpackU64ToI64LE(dst, v.payload[cm.packedOff:int(cm.packedOff)+int(cm.packedLen)], cm.bitWidth)
		if cm.baseInt != 0 {
			vccAddConstImpl(dst, dst, cm.baseInt)
		}
		return dst, nil
	case VCCEncIntAffine:
		p := cm.parent
		var pBuf []int64
		if sc.seen[p] {
			pBuf = sc.ints[p][:v.rows]
		} else {
			if cap(sc.ints[p]) < v.rows {
				sc.ints[p] = make([]int64, v.rows)
			}
			var err error
			pBuf, err = v.decodeIntColRecursive(p, sc.ints[p][:v.rows], sc)
			if err != nil {
				return dst[:0], err
			}
			sc.ints[p] = pBuf
			sc.seen[p] = true
		}
		unpackU64ToI64LE(dst, v.payload[cm.packedOff:int(cm.packedOff)+int(cm.packedLen)], cm.bitWidth)
		mul := cm.mul
		div := cm.div
		if div <= 1 {
			if mul == 1 {
				vccAddDeltaImpl(dst, pBuf, dst, cm.baseInt)
			} else {
				mU := uint64(mul)
				baseU := uint64(cm.baseInt)
				for i := range v.rows {
					dst[i] = int64(mU*uint64(pBuf[i]) + baseU + uint64(dst[i]))
				}
			}
		} else {
			vcc2ApplyAffineDivLoop(dst, pBuf, mul, div, cm.baseInt, false)
		}
		for ei := range int(cm.excCount) {
			off := int(cm.excOff) + ei*12
			er := binary.LittleEndian.Uint32(v.payload[off : off+4])
			ev := int64(binary.LittleEndian.Uint64(v.payload[off+4 : off+12]))
			dst[er] = ev
		}
		return dst, nil
	case VCCEncIntFORRANS:
		wantLen := vccPackedBytes(v.rows, cm.bitWidth)
		if cm.subFlags&vcc2IntFORFlagU8 != 0 {
			wantLen = v.rows
		}
		raw, _, err := DecodeRANSInto(sc.ransBuf[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], wantLen, &sc.rans)
		sc.ransBuf = raw
		if err != nil || len(raw) != wantLen {
			return dst[:0], ErrVCC2Corrupt
		}
		if cm.subFlags&vcc2IntFORFlagU8 != 0 {
			baseU := uint64(cm.baseInt)
			for i := range v.rows {
				dst[i] = int64(baseU + uint64(raw[i]))
			}
		} else {
			unpackU64ToI64LE(dst, raw, cm.bitWidth)
			if cm.baseInt != 0 {
				vccAddConstImpl(dst, dst, cm.baseInt)
			}
		}
		return dst, nil
	case VCCEncIntDeltaFORRANS:
		order := 1
		if cm.subFlags&vcc2DeltaOrder2 != 0 {
			order = 2
		}
		dLen := v.rows - order
		dst[0] = cm.baseInt
		if order == 2 {
			dst[1] = cm.secondInt
		}
		dMin := uint64(cm.mul)
		if cm.bitWidth == 0 {
			if order == 1 {
				cur := uint64(cm.baseInt)
				for i := 1; i < v.rows; i++ {
					cur += dMin
					dst[i] = int64(cur)
				}
			} else {
				prev := uint64(cm.baseInt)
				cur := uint64(cm.secondInt)
				step := cur - prev
				for i := 2; i < v.rows; i++ {
					step += dMin
					cur += step
					dst[i] = int64(cur)
				}
			}
			return dst, nil
		}
		var raw []byte
		if cm.subFlags&vcc2DeltaRANS != 0 {
			wantLen := vccPackedBytes(dLen, cm.bitWidth)
			if cm.subFlags&vcc2DeltaU8 != 0 {
				wantLen = dLen
			}
			var err error
			raw, _, err = DecodeRANSInto(sc.ransBuf[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], wantLen, &sc.rans)
			sc.ransBuf = raw
			if err != nil || len(raw) != wantLen {
				return dst[:0], ErrVCC2Corrupt
			}
		} else {
			raw = v.payload[cm.resOff : cm.resOff+cm.resLen]
		}
		if cm.subFlags&vcc2DeltaU8 != 0 {
			if order == 1 {
				cur := uint64(cm.baseInt)
				for i := range dLen {
					cur += dMin + uint64(raw[i])
					dst[i+1] = int64(cur)
				}
			} else {
				prev := uint64(cm.baseInt)
				cur := uint64(cm.secondInt)
				step := cur - prev
				for i := range dLen {
					step += dMin + uint64(raw[i])
					cur += step
					dst[i+2] = int64(cur)
				}
			}
			return dst, nil
		}
		unpackU64ToI64LE(dst[order:], raw, cm.bitWidth)
		if order == 1 {
			cur := uint64(cm.baseInt)
			for i := 1; i < v.rows; i++ {
				cur += dMin + uint64(dst[i])
				dst[i] = int64(cur)
			}
		} else {
			prev := uint64(cm.baseInt)
			cur := uint64(cm.secondInt)
			step := cur - prev
			for i := 2; i < v.rows; i++ {
				step += dMin + uint64(dst[i])
				cur += step
				dst[i] = int64(cur)
			}
		}
		return dst, nil
	case VCCEncIntDictRANS:
		dc := int(cm.dictCount)
		var dictVals [256]int64
		dOff := int(cm.dictBytesOff)
		for i := range dc {
			dictVals[i] = int64(binary.LittleEndian.Uint64(v.payload[dOff+i*8:]))
		}
		codes, _, err := DecodeRANSInto(sc.ransBuf[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], v.rows, &sc.rans)
		sc.ransBuf = codes
		if err != nil || len(codes) != v.rows {
			return dst[:0], ErrVCC2Corrupt
		}
		if !vcc2CheckBytesBelow(codes, dc) {
			return dst[:0], ErrVCC2Corrupt
		}
		for i, c := range codes {
			dst[i] = dictVals[c]
		}
		return dst, nil
	case VCCEncIntAffineV2:
		p := cm.parent
		var pBuf []int64
		if sc.seen[p] {
			pBuf = sc.ints[p][:v.rows]
		} else {
			if cap(sc.ints[p]) < v.rows {
				sc.ints[p] = make([]int64, v.rows)
			}
			var err error
			pBuf, err = v.decodeIntColRecursive(p, sc.ints[p][:v.rows], sc)
			if err != nil {
				return dst[:0], err
			}
			sc.ints[p] = pBuf
			sc.seen[p] = true
		}
		if cm.bitWidth == 0 {
			clear(dst)
		} else if cm.subFlags&vcc2AffFlagRANS != 0 {
			wantLen := vccPackedBytes(v.rows, cm.bitWidth)
			if cm.subFlags&vcc2AffFlagU8 != 0 {
				wantLen = v.rows
			}
			raw, _, err := DecodeRANSInto(sc.ransBuf[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], wantLen, &sc.rans)
			sc.ransBuf = raw
			if err != nil || len(raw) != wantLen {
				return dst[:0], ErrVCC2Corrupt
			}
			if cm.subFlags&vcc2AffFlagU8 != 0 {
				for i := range v.rows {
					dst[i] = int64(raw[i])
				}
			} else {
				unpackU64ToI64LE(dst, raw, cm.bitWidth)
			}
		} else {
			unpackU64ToI64LE(dst, v.payload[cm.resOff:cm.resOff+cm.resLen], cm.bitWidth)
		}
		mul := cm.mul
		div := cm.div
		roundHalf := cm.subFlags&vcc2AffFlagRound != 0
		if div <= 1 {
			if mul == 1 {
				vccAddDeltaImpl(dst, pBuf, dst, cm.baseInt)
			} else {
				mU := uint64(mul)
				baseU := uint64(cm.baseInt)
				for i := range v.rows {
					dst[i] = int64(mU*uint64(pBuf[i]) + baseU + uint64(dst[i]))
				}
			}
		} else {
			vcc2ApplyAffineDivLoop(dst, pBuf, mul, div, cm.baseInt, roundHalf)
		}
		for ei := range int(cm.excCount) {
			off := int(cm.excOff) + ei*12
			er := binary.LittleEndian.Uint32(v.payload[off : off+4])
			ev := int64(binary.LittleEndian.Uint64(v.payload[off+4 : off+12]))
			dst[er] = ev
		}
		return dst, nil
	default:
		return dst[:0], ErrVCC2Corrupt
	}
}

// DecodeStringCodesInto decodes dictionary codes for a VCCEncStrDict,
// VCCEncStrDictRANS, VCCEncStrFDFromDict, or VCCEncStrFDFromDictRANS column
// (walking only its MST parent chain) into dst with 0 B/op, 0 allocs/op warm.
func (v *VCC2View) DecodeStringCodesInto(col int, dst []uint16, sc *VCC2DecodeScratch) ([]uint16, error) {
	if col < 0 || col >= v.colCount || v.cols[col].kind != VCC2String {
		return dst[:0], ErrVCC2Corrupt
	}
	cm := &v.cols[col]
	if cm.enc != VCCEncStrDict && cm.enc != VCCEncStrDictRANS && cm.enc != VCCEncStrFDFromDict && cm.enc != VCCEncStrFDFromDictRANS {
		return dst[:0], ErrVCC2Corrupt
	}
	if cap(dst) < v.rows {
		dst = make([]uint16, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	if v.rows == 0 {
		return dst, nil
	}
	if sc == nil {
		var local VCC2DecodeScratch
		sc = &local
	}
	clear(sc.seen[:v.colCount])
	return v.decodeStrCodesRecursive(col, dst, sc)
}

func (v *VCC2View) decodeStrCodesRecursive(col int, dst []uint16, sc *VCC2DecodeScratch) ([]uint16, error) {
	cm := &v.cols[col]
	switch cm.enc {
	case VCCEncStrDict:
		cOff := int(cm.codesOff)
		if cm.dictCount <= 256 {
			unpackU16LE(dst, v.payload[cOff:cOff+v.rows], 8)
		} else {
			unpackU16LE(dst, v.payload[cOff:cOff+v.rows*2], 16)
		}
		return dst, nil
	case VCCEncStrDictRANS:
		dc := int(cm.dictCount)
		cPay := v.payload[cm.resOff : cm.resOff+cm.resLen]
		switch cm.subFlags {
		case vcc2StrDictModeU8RANS:
			raw, _, err := DecodeRANSInto(sc.ransBuf[:0], cPay, v.rows, &sc.rans)
			sc.ransBuf = raw
			if err != nil || len(raw) != v.rows {
				return dst[:0], ErrVCC2Corrupt
			}
			if !vcc2CheckBytesBelow(raw, dc) {
				return dst[:0], ErrVCC2Corrupt
			}
			unpackU16LE(dst, raw, 8)
		case vcc2StrDictModeU16Split:
			hiLen := int(binary.LittleEndian.Uint32(cPay[0:4]))
			hi, _, err1 := DecodeRANSInto(sc.ransBuf[:0], cPay[4:4+hiLen], v.rows, &sc.rans)
			sc.ransBuf = hi
			lo, _, err2 := DecodeRANSInto(sc.ransBuf2[:0], cPay[4+hiLen:], v.rows, &sc.rans)
			sc.ransBuf2 = lo
			if err1 != nil || err2 != nil || len(hi) != v.rows || len(lo) != v.rows {
				return dst[:0], ErrVCC2Corrupt
			}
			for i := range v.rows {
				c := (uint16(hi[i]) << 8) | uint16(lo[i])
				if int(c) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
				dst[i] = c
			}
		case vcc2StrDictModeBitpack:
			unpackU16LE(dst, cPay, cm.bitWidth)
			if !vcc2CheckU16Below(dst, dc) {
				return dst[:0], ErrVCC2Corrupt
			}
		case vcc2StrDictModeBitpackRANS:
			wantLen := vccPackedBytes(v.rows, cm.bitWidth)
			raw, _, err := DecodeRANSInto(sc.ransBuf[:0], cPay, wantLen, &sc.rans)
			sc.ransBuf = raw
			if err != nil || len(raw) != wantLen {
				return dst[:0], ErrVCC2Corrupt
			}
			unpackU16LE(dst, raw, cm.bitWidth)
			if !vcc2CheckU16Below(dst, dc) {
				return dst[:0], ErrVCC2Corrupt
			}
		default:
			return dst[:0], ErrVCC2Corrupt
		}
		return dst, nil
	case VCCEncStrFDFromDict, VCCEncStrFDFromDictRANS:
		p := cm.parent
		var pCodes []uint16
		if sc.seen[p] {
			pCodes = sc.codes[p][:v.rows]
		} else {
			if cap(sc.codes[p]) < v.rows {
				sc.codes[p] = make([]uint16, v.rows)
			}
			var err error
			pCodes, err = v.decodeStrCodesRecursive(p, sc.codes[p][:v.rows], sc)
			if err != nil {
				return dst[:0], err
			}
			sc.codes[p] = pCodes
			sc.seen[p] = true
		}
		if cm.enc == VCCEncStrFDFromDict {
			mOff := int(cm.mapOff)
			if cm.dictCount <= 256 {
				for i := range v.rows {
					dst[i] = uint16(v.payload[mOff+int(pCodes[i])])
				}
			} else {
				for i := range v.rows {
					dst[i] = binary.LittleEndian.Uint16(v.payload[mOff+int(pCodes[i])*2:])
				}
			}
			for ei := range int(cm.excCount) {
				off := int(cm.excOff) + ei*6
				er := binary.LittleEndian.Uint32(v.payload[off : off+4])
				ec := binary.LittleEndian.Uint16(v.payload[off+4 : off+6])
				dst[er] = ec
			}
			return dst, nil
		}
		// VCCEncStrFDFromDictRANS
		dc := int(cm.dictCount)
		codeB := 1
		if dc > 256 {
			codeB = 2
		}
		var mapRaw []byte
		if cm.subFlags&vcc2FDFlagMapRANS != 0 {
			wantLen := int(cm.mapLen) * codeB
			var err error
			mapRaw, _, err = DecodeRANSInto(sc.tmpBuf[:0], v.payload[cm.mapOff:cm.mapOff+cm.mapPayLen], wantLen, &sc.rans)
			sc.tmpBuf = mapRaw
			if err != nil || len(mapRaw) != wantLen {
				return dst[:0], ErrVCC2Corrupt
			}
		} else {
			mapRaw = v.payload[cm.mapOff : cm.mapOff+cm.mapPayLen]
		}
		if codeB == 1 {
			if !vcc2CheckBytesBelow(mapRaw, dc) {
				return dst[:0], ErrVCC2Corrupt
			}
			for i, pc := range pCodes {
				dst[i] = uint16(mapRaw[pc])
			}
		} else {
			for i := 0; i < len(mapRaw); i += 2 {
				if int(binary.LittleEndian.Uint16(mapRaw[i:])) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
			}
			for i, pc := range pCodes {
				dst[i] = binary.LittleEndian.Uint16(mapRaw[int(pc)*2:])
			}
		}
		if cm.subFlags&vcc2FDFlagExcRANS != 0 {
			excPay := v.payload[cm.excOff : cm.excOff+cm.excPayLen]
			rRowLen := int(binary.LittleEndian.Uint32(excPay[0:4]))
			rowBytes, _, e1 := DecodeRANSInto(sc.ransBuf[:0], excPay[4:4+rRowLen], int(cm.excCount)*4, &sc.rans)
			sc.ransBuf = rowBytes
			codeBytes, _, e2 := DecodeRANSInto(sc.ransBuf2[:0], excPay[4+rRowLen:], int(cm.excCount)*2, &sc.rans)
			sc.ransBuf2 = codeBytes
			if e1 != nil || e2 != nil || len(rowBytes) != int(cm.excCount)*4 || len(codeBytes) != int(cm.excCount)*2 {
				return dst[:0], ErrVCC2Corrupt
			}
			var prev uint32
			for ei := range int(cm.excCount) {
				d := binary.LittleEndian.Uint32(rowBytes[ei*4:])
				er := prev + d
				if er >= uint32(v.rows) || (ei > 0 && d == 0) {
					return dst[:0], ErrVCC2Corrupt
				}
				ec := binary.LittleEndian.Uint16(codeBytes[ei*2:])
				if int(ec) >= dc {
					return dst[:0], ErrVCC2Corrupt
				}
				dst[er] = ec
				prev = er
			}
		} else {
			for ei := range int(cm.excCount) {
				off := int(cm.excOff) + ei*6
				er := binary.LittleEndian.Uint32(v.payload[off : off+4])
				ec := binary.LittleEndian.Uint16(v.payload[off+4 : off+6])
				dst[er] = ec
			}
		}
		return dst, nil
	default:
		return dst[:0], ErrVCC2Corrupt
	}
}

// DecodeStringColumnInto decodes any VCC2 string column into dst and arena with
// 0 B/op, 0 allocs/op warm when dst, arena, and sc are reused.
func (v *VCC2View) DecodeStringColumnInto(col int, dst [][]byte, arena []byte, sc *VCC2DecodeScratch) ([][]byte, []byte, error) {
	if col < 0 || col >= v.colCount || v.cols[col].kind != VCC2String {
		return dst[:0], arena[:0], ErrVCC2Corrupt
	}
	if cap(dst) < v.rows {
		dst = make([][]byte, v.rows)
	} else {
		dst = dst[:v.rows]
	}
	if v.rows == 0 {
		return dst, arena[:0], nil
	}
	if sc == nil {
		var local VCC2DecodeScratch
		sc = &local
	}
	cm := &v.cols[col]
	switch cm.enc {
	case VCCEncStrRaw:
		for r := range v.rows {
			s := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+r*4:])
			e := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+(r+1)*4:])
			dst[r] = v.payload[int(cm.rawBytesOff)+int(s) : int(cm.rawBytesOff)+int(e)]
		}
		return dst, arena[:0], nil
	case VCCEncStrRawRANS:
		raw, _, err := DecodeRANSInto(arena[:0], v.payload[cm.resOff:cm.resOff+cm.resLen], 0, &sc.rans)
		if err != nil {
			return dst[:0], raw[:0], ErrVCC2Corrupt
		}
		switch cm.subFlags {
		case vcc2StrRawOffFixed:
			fl := int(binary.LittleEndian.Uint32(v.payload[cm.dictLenOff : cm.dictLenOff+4]))
			if uint64(fl)*uint64(v.rows) != uint64(len(raw)) {
				return dst[:0], raw[:0], ErrVCC2Corrupt
			}
			for r := range v.rows {
				dst[r] = raw[r*fl : (r+1)*fl]
			}
		case vcc2StrRawOffU8:
			lens, _, err2 := DecodeRANSInto(sc.tmpBuf[:0], v.payload[cm.dictLenOff:cm.dictLenOff+cm.dictLenLen], v.rows, &sc.rans)
			sc.tmpBuf = lens
			if err2 != nil || len(lens) != v.rows {
				return dst[:0], raw[:0], ErrVCC2Corrupt
			}
			pos := 0
			for r := range v.rows {
				l := int(lens[r])
				if pos+l > len(raw) {
					return dst[:0], raw[:0], ErrVCC2Corrupt
				}
				dst[r] = raw[pos : pos+l]
				pos += l
			}
			if pos != len(raw) {
				return dst[:0], raw[:0], ErrVCC2Corrupt
			}
		case vcc2StrRawOffRaw:
			offs := v.payload[cm.dictLenOff : cm.dictLenOff+cm.dictLenLen]
			total := int(binary.LittleEndian.Uint32(offs[v.rows*4:]))
			if total != len(raw) {
				return dst[:0], raw[:0], ErrVCC2Corrupt
			}
			for r := range v.rows {
				s := binary.LittleEndian.Uint32(offs[r*4:])
				e := binary.LittleEndian.Uint32(offs[(r+1)*4:])
				dst[r] = raw[s:e]
			}
		default:
			return dst[:0], raw[:0], ErrVCC2Corrupt
		}
		return dst, raw, nil
	case VCCEncStrDict, VCCEncStrDictRANS, VCCEncStrFDFromDict, VCCEncStrFDFromDictRANS:
		if cap(sc.codes[col]) < v.rows {
			sc.codes[col] = make([]uint16, v.rows)
		}
		clear(sc.seen[:v.colCount])
		codes, err := v.decodeStrCodesRecursive(col, sc.codes[col][:v.rows], sc)
		if err != nil {
			return dst[:0], arena[:0], err
		}
		sc.codes[col] = codes
		for r := range v.rows {
			b, ok := v.DictEntryBytes(col, codes[r])
			if !ok {
				return dst[:0], arena[:0], ErrVCC2Corrupt
			}
			dst[r] = b
		}
		return dst, arena[:0], nil
	case VCCEncStrHexPack:
		const hexLower = "0123456789abcdef"
		const hexUpper = "0123456789ABCDEF"
		digits := hexLower
		if cm.subFlags&vcc2HexFlagUpper != 0 {
			digits = hexUpper
		}
		data := v.payload[cm.resOff : cm.resOff+cm.resLen]
		if cm.subFlags&vcc2HexFlagFixedLen != 0 {
			fl := int(cm.hexFixed)
			hasDash := cm.subFlags&vcc2HexFlagHasDash != 0
			need := v.rows * fl
			if cap(arena) < need {
				arena = make([]byte, need)
			}
			arena = arena[:need]
			wp := 0
			ap := 0
			for r := range v.rows {
				start := ap
				for i := range fl {
					if hasDash && i < 64 && (cm.hexDash&(uint64(1)<<uint(i))) != 0 {
						arena[ap] = '-'
						ap++
						continue
					}
					var nib byte
					if wp&1 == 0 {
						nib = data[wp>>1] >> 4
					} else {
						nib = data[wp>>1] & 0x0f
					}
					arena[ap] = digits[nib]
					ap++
					wp++
				}
				dst[r] = arena[start:ap]
			}
			return dst, arena, nil
		}
		offs := v.payload[cm.rawOffStart:]
		total := int(binary.LittleEndian.Uint32(offs[v.rows*4:]))
		if cap(arena) < total {
			arena = make([]byte, total)
		}
		arena = arena[:total]
		for r := range v.rows {
			s := int(binary.LittleEndian.Uint32(offs[r*4:]))
			e := int(binary.LittleEndian.Uint32(offs[(r+1)*4:]))
			for wp := s; wp < e; wp++ {
				var nib byte
				if wp&1 == 0 {
					nib = data[wp>>1] >> 4
				} else {
					nib = data[wp>>1] & 0x0f
				}
				arena[wp] = digits[nib]
			}
			dst[r] = arena[s:e]
		}
		return dst, arena, nil
	case VCCEncStrDotQuad:
		need := v.rows * 4
		if cap(sc.tmpBuf) < need {
			sc.tmpBuf = make([]byte, need)
		}
		var planes [4][]byte
		for pi := range 4 {
			dstP := sc.tmpBuf[pi*v.rows : (pi+1)*v.rows]
			p, _, err := DecodeRANSInto(dstP[:0], v.payload[cm.quadOff[pi]:cm.quadOff[pi]+cm.quadLen[pi]], v.rows, &sc.rans)
			if err != nil || len(p) != v.rows {
				return dst[:0], arena[:0], ErrVCC2Corrupt
			}
			planes[pi] = p
		}
		maxArena := v.rows * 15
		if cap(arena) < maxArena {
			arena = make([]byte, 0, maxArena)
		} else {
			arena = arena[:0]
		}
		// Track offsets first to survive if arena somehow didn't hold (it always does since IPv4 <= 15B).
		for r := range v.rows {
			start := len(arena)
			arena = vcc2AppendIPv4(arena, planes[0][r], planes[1][r], planes[2][r], planes[3][r])
			dst[r] = arena[start:len(arena)]
		}
		return dst, arena, nil
	default:
		return dst[:0], arena[:0], ErrVCC2Corrupt
	}
}

// DictEntryBytes returns the raw byte slice for dictionary code inside col (zero-copy).
func (v *VCC2View) DictEntryBytes(col int, code uint16) ([]byte, bool) {
	if col < 0 || col >= v.colCount {
		return nil, false
	}
	cm := &v.cols[col]
	if (cm.enc != VCCEncStrDict && cm.enc != VCCEncStrDictRANS && cm.enc != VCCEncStrFDFromDict && cm.enc != VCCEncStrFDFromDictRANS) || uint32(code) >= cm.dictCount {
		return nil, false
	}
	s := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+int(code)*4:])
	e := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+(int(code)+1)*4:])
	return v.payload[int(cm.dictBytesOff)+int(s) : int(cm.dictBytesOff)+int(e)], true
}

// DecodeStringAtInto appends string cell (col, row) into dst with 0 B/op, 0 allocs/op warm.
func (v *VCC2View) DecodeStringAtInto(col, row int, dst []byte) ([]byte, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows || v.cols[col].kind != VCC2String {
		return dst, false
	}
	cm := &v.cols[col]
	if cm.enc == VCCEncStrRaw {
		s := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+row*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+(row+1)*4:])
		return append(dst, v.payload[int(cm.rawBytesOff)+int(s):int(cm.rawBytesOff)+int(e)]...), true
	}
	if cm.enc == VCCEncStrHexPack {
		const hexLower = "0123456789abcdef"
		const hexUpper = "0123456789ABCDEF"
		digits := hexLower
		if cm.subFlags&vcc2HexFlagUpper != 0 {
			digits = hexUpper
		}
		data := v.payload[cm.resOff : cm.resOff+cm.resLen]
		if cm.subFlags&vcc2HexFlagFixedLen != 0 {
			fl := int(cm.hexFixed)
			hasDash := cm.subFlags&vcc2HexFlagHasDash != 0
			hexLen := fl
			if hasDash {
				hexLen = 0
				for i := range fl {
					if i >= 64 || (cm.hexDash&(uint64(1)<<uint(i))) == 0 {
						hexLen++
					}
				}
			}
			wp := row * hexLen
			for i := range fl {
				if hasDash && i < 64 && (cm.hexDash&(uint64(1)<<uint(i))) != 0 {
					dst = append(dst, '-')
					continue
				}
				var nib byte
				if wp&1 == 0 {
					nib = data[wp>>1] >> 4
				} else {
					nib = data[wp>>1] & 0x0f
				}
				dst = append(dst, digits[nib])
				wp++
			}
			return dst, true
		}
		offs := v.payload[cm.rawOffStart:]
		s := int(binary.LittleEndian.Uint32(offs[row*4:]))
		e := int(binary.LittleEndian.Uint32(offs[(row+1)*4:]))
		for wp := s; wp < e; wp++ {
			var nib byte
			if wp&1 == 0 {
				nib = data[wp>>1] >> 4
			} else {
				nib = data[wp>>1] & 0x0f
			}
			dst = append(dst, digits[nib])
		}
		return dst, true
	}
	if cm.enc == VCCEncStrDict || cm.enc == VCCEncStrFDFromDict || (cm.enc == VCCEncStrFDFromDictRANS && cm.subFlags&vcc2FDFlagExcRANS == 0) {
		if code, ok := v.strCodeAtFast(col, row); ok {
			b, ok := v.DictEntryBytes(col, code)
			if !ok {
				return dst, false
			}
			return append(dst, b...), true
		}
	}
	// Fallback for rANS-coded point reads (correctness path).
	var sc VCC2DecodeScratch
	return v.DecodeStringAtWithScratchInto(col, row, dst, &sc)
}

// DecodeStringAtWithScratchInto appends string cell (col, row) into dst, reusing sc.
func (v *VCC2View) DecodeStringAtWithScratchInto(col, row int, dst []byte, sc *VCC2DecodeScratch) ([]byte, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows || v.cols[col].kind != VCC2String {
		return dst, false
	}
	cm := &v.cols[col]
	if cm.enc == VCCEncStrRaw || cm.enc == VCCEncStrHexPack {
		return v.DecodeStringAtInto(col, row, dst)
	}
	if cm.enc == VCCEncStrDict || cm.enc == VCCEncStrFDFromDict {
		if code, ok := v.strCodeAtFast(col, row); ok {
			if b, ok := v.DictEntryBytes(col, code); ok {
				return append(dst, b...), true
			}
		}
	}
	var rowsBuf [][]byte
	var arena []byte
	var err error
	rowsBuf, arena, err = v.DecodeStringColumnInto(col, rowsBuf, arena, sc)
	if err != nil {
		return dst, false
	}
	return append(dst, rowsBuf[row]...), true
}

func (v *VCC2View) strCodeAtFast(col, row int) (uint16, bool) {
	cm := &v.cols[col]
	if cm.enc == VCCEncStrDict {
		if cm.dictCount <= 256 {
			return uint16(v.payload[int(cm.codesOff)+row]), true
		}
		return binary.LittleEndian.Uint16(v.payload[int(cm.codesOff)+row*2:]), true
	}
	if cm.enc == VCCEncStrFDFromDict {
		if cm.excCount > 0 {
			if idx, hit := vccFindExcIndex(v.payload[cm.excOff:], int(cm.excCount), 6, uint32(row)); hit {
				return binary.LittleEndian.Uint16(v.payload[int(cm.excOff)+idx*6+4:]), true
			}
		}
		pc, ok := v.strCodeAtFast(cm.parent, row)
		if !ok {
			return 0, false
		}
		if cm.dictCount <= 256 {
			return uint16(v.payload[int(cm.mapOff)+int(pc)]), true
		}
		return binary.LittleEndian.Uint16(v.payload[int(cm.mapOff)+int(pc)*2:]), true
	}
	if cm.enc == VCCEncStrFDFromDictRANS && cm.subFlags&vcc2FDFlagExcRANS == 0 {
		if cm.excCount > 0 {
			if idx, hit := vccFindExcIndex(v.payload[cm.excOff:], int(cm.excCount), 6, uint32(row)); hit {
				return binary.LittleEndian.Uint16(v.payload[int(cm.excOff)+idx*6+4:]), true
			}
		}
		if cm.subFlags&vcc2FDFlagMapRANS == 0 {
			pc, ok := v.strCodeAtFast(cm.parent, row)
			if !ok {
				return 0, false
			}
			if cm.dictCount <= 256 {
				return uint16(v.payload[int(cm.mapOff)+int(pc)]), true
			}
			return binary.LittleEndian.Uint16(v.payload[int(cm.mapOff)+int(pc)*2:]), true
		}
	}
	return 0, false
}
