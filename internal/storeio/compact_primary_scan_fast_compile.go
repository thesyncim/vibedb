package storeio

import "encoding/binary"

func (f *CompactPrimaryScanFast) packCompiledDictAlignedOff(
	d *CompactPrimaryScanDecoder,
	op *scanCompiledOp,
	stride, skelUsed int,
) (uint16, int, bool) {
	base := (skelUsed + 15) &^ 15
	cnt := int(op.dCount)
	total := cnt * stride
	if cnt == 0 || base+total > scanSkeletonBytes {
		return 0, skelUsed, false
	}
	first := int(op.dFirst)
	frags := d.fragments[:]
	maxLen := stride - 1
	for id := range cnt {
		ol := f.dictOL[first+id]
		fs, fl := int(ol&0xffff), int(ol>>16)
		if fl > maxLen || fs+stride > len(frags) {
			return 0, skelUsed, false
		}
		p := base + id*stride
		copy(f.skelBuf[p:p+stride], frags[fs:fs+stride])
		f.skelBuf[p+maxLen] = byte(fl)
	}
	return uint16(base), base + total, true
}

func validateAffineHole(e *scanExtHole, rows int) bool {
	if len(e.static)+len(e.prefix) > 32 || len(e.suffix) > 1 {
		return false
	}
	endVal := e.base + e.step*int64(max(rows-1, 0))
	if e.pad != 0 && e.width == 8 {
		return e.base >= 0 && e.base < 100_000_000 && endVal >= 0 && endVal < 100_000_000
	}
	return affineNoPad(e.pad, e.width, e.base, endVal)
}

func readCrossFDMapID(src []byte, idx, width int) int {
	if width == 1 {
		return int(src[idx])
	}
	return int(binary.LittleEndian.Uint16(src[idx*2:]))
}

func crossFDDictSpan(ce *scanExtHole, bID int) (dStart, dEnd int, ok bool) {
	if bID != 0 {
		dStart = int(binary.LittleEndian.Uint16(ce.alpha[(bID-1)*2:]))
	}
	dEnd = int(binary.LittleEndian.Uint16(ce.alpha[bID*2:]))
	return dStart, dEnd, dEnd >= dStart && dEnd <= len(ce.prefix)
}

func dictBucketOp(maxLen int, exact, fused bool) (int, uint8) {
	var base uint8
	switch {
	case fused && exact:
		base = cmpOpFusedDict16Exact
	case fused:
		base = cmpOpFusedDict16
	case exact:
		base = cmpOpDict16Exact
	default:
		base = cmpOpDict16
	}
	limit := maxLen
	if fused {
		limit++
	}
	switch {
	case limit <= 16:
		return 16, base
	case limit <= 32:
		return 32, base + 1
	case limit <= 64:
		return 64, base + 2
	case limit <= 128:
		return 128, base + 3
	default:
		return 0, cmpOpDictVar
	}
}

func validateExtHoles(eOps []scanExtHole, shapeRows, leafRows int, lastRef *[scanSkeletonMaxHoles]int8) bool {
	holes := len(eOps)
	for i := range holes {
		lastRef[i] = -1
	}
	dateLimit := int64(compactDaysBeforeYear(10_000))
	for h := range holes {
		e := &eOps[h]
		switch e.kind {
		case scanExtDictFrag:
		case scanExtFOR:
			if len(e.static) >= 32 {
				return false
			}
		case scanExtDate:
			if len(e.static) > 32 || e.base < 0 || e.base+int64(e.mask) >= dateLimit || e.base < -1<<30 {
				return false
			}
		case scanExtRankAffine:
			if !validateAffineHole(e, leafRows) {
				return false
			}
		case scanExtPrefixIntLinear:
			if !validateAffineHole(e, shapeRows) {
				return false
			}
		case scanExtCrossFD:
			if e.pad == 0 || (e.width != 1 && e.width != 2) {
				return false
			}
			refHole := int(e.dFirst)
			if refHole >= h || refHole >= holes {
				return false
			}
			if int8(h) > lastRef[refHole] {
				lastRef[refHole] = int8(h)
			}
			refDictCount, excCount, mapWidth, dCount := int(e.mask), int(e.step), int(e.width), int(e.dCount)
			for rID := range refDictCount {
				if readCrossFDMapID(e.suffix, rID, mapWidth) >= dCount {
					return false
				}
			}
			if excCount != 0 {
				stride := 2 + mapWidth
				if excCount*stride > len(e.data) {
					return false
				}
				for ex := range excCount {
					if readCrossFDMapID(e.data[ex*stride+2:], 0, mapWidth) >= dCount {
						return false
					}
				}
			}
		default:
			return false
		}
	}
	return true
}

func (f *CompactPrimaryScanFast) tryFuseCrossFDChain(
	d *CompactPrimaryScanDecoder,
	eOps []scanExtHole,
	lastRef *[scanSkeletonMaxHoles]int8,
	h, localSkel int,
) (op scanCompiledOp, endH, newLocalSkel int, fused bool) {
	holes := len(eOps)
	e := &eOps[h]
	endH = h
	for next := h + 1; next < holes; next++ {
		ce := &eOps[next]
		if ce.kind != scanExtCrossFD || ce.step != 0 || int(ce.dFirst) < h || int(ce.dFirst) >= next {
			break
		}
		endH = next
	}
	if endH <= h || int(e.dCount) > 64 {
		return op, h, localSkel, false
	}
	for r := h; r <= endH; r++ {
		if int(lastRef[r]) > endH {
			return op, h, localSkel, false
		}
	}
	cnt, first, maxComb := int(e.dCount), int(e.dFirst), 0
	var chainID [scanSkeletonMaxHoles]int
	for id := range cnt {
		chainID[0] = id
		total := int(f.dictOL[first+id] >> 16)
		for sub := h + 1; sub <= endH; sub++ {
			ce := &eOps[sub]
			rID := chainID[int(ce.dFirst)-h]
			if rID >= int(ce.mask) {
				return op, h, localSkel, false
			}
			bID := readCrossFDMapID(ce.suffix, rID, int(ce.width))
			chainID[sub-h] = bID
			dStart, dEnd, spanOK := crossFDDictSpan(ce, bID)
			if !spanOK {
				return op, h, localSkel, false
			}
			total += len(ce.static) + (dEnd - dStart)
		}
		if total > maxComb {
			maxComb = total
		}
	}
	stride, opKind := dictBucketOp(maxComb, e.pad&4 != 0 && e.width != 0, true)
	if stride == 0 || localSkel+cnt*stride+1 > len(f.skelBuf) {
		return op, h, localSkel, false
	}
	base := localSkel
	for id := range cnt {
		chainID[0] = id
		p := base + id*stride
		ol := f.dictOL[first+id]
		fs, fl := int(ol&0xffff), int(ol>>16)
		el := copy(f.skelBuf[p+1:p+stride], d.fragments[fs:fs+fl])
		for sub := h + 1; sub <= endH; sub++ {
			ce := &eOps[sub]
			rID := chainID[int(ce.dFirst)-h]
			bID := readCrossFDMapID(ce.suffix, rID, int(ce.width))
			chainID[sub-h] = bID
			dStart, dEnd, _ := crossFDDictSpan(ce, bID)
			el += copy(f.skelBuf[p+1+el:p+stride], ce.static)
			el += copy(f.skelBuf[p+1+el:p+stride], ce.prefix[dStart:dEnd])
		}
		f.skelBuf[p] = byte(el)
	}
	return scanCompiledOp{
		kind: opKind, width: e.width, staticOff: uint16(base),
		dCount: e.dCount, mask: e.mask, data: e.data,
	}, endH, base + cnt*stride, true
}

func (f *CompactPrimaryScanFast) tryCompileShape10(
	d *CompactPrimaryScanDecoder,
	plan *scanCompiledPlan,
	shapeRows, localSkel, fragsLen int,
) int {
	if plan.opCount != 10 || plan.tailLen != 2 ||
		plan.ops[0].kind != cmpOpDict16Exact || plan.ops[0].width == 0 || plan.ops[0].width > 8 ||
		plan.ops[1].kind != cmpOpDict16 || plan.ops[1].width == 0 || plan.ops[1].width > 8 ||
		plan.ops[2].kind != cmpOpRankAffine || plan.ops[2].staticLen >= 16 || plan.ops[2].extra != 0 ||
		plan.ops[3].kind != cmpOpRankAffine || plan.ops[3].staticLen >= 16 || plan.ops[3].extra != 1 ||
		plan.ops[3].base != plan.ops[2].base || plan.ops[3].step != plan.ops[2].step ||
		plan.ops[4].kind != cmpOpDict128Exact || plan.ops[4].width == 0 || plan.ops[4].width > 8 ||
		plan.ops[5].kind != cmpOpDate1900 || plan.ops[5].width > 32 || plan.ops[5].staticLen >= 32 ||
		plan.ops[6].kind != cmpOpDict32 || plan.ops[6].width == 0 || plan.ops[6].width > 8 ||
		plan.ops[7].kind != cmpOpDict32Exact || plan.ops[7].width == 0 || plan.ops[7].width > 8 ||
		(plan.ops[8].kind != cmpOpFOR1000 && plan.ops[8].kind != cmpOpFORUint6) || plan.ops[8].width == 0 || plan.ops[8].width > 32 || plan.ops[8].staticLen >= 16 {
		return localSkel
	}
	switch plan.ops[9].kind {
	case cmpOpFusedDict32Exact:
		if plan.ops[9].width > 0 && plan.ops[9].width <= 8 {
			plan.fastID = 1
		}
	case cmpOpFusedDict64Exact:
		if plan.ops[9].width > 0 && plan.ops[9].width <= 8 {
			plan.fastID = 2
		}
	}
	if plan.fastID == 0 {
		return localSkel
	}
	first4, cnt4 := int(plan.ops[4].dFirst), int(plan.ops[4].dCount)
	maxFrag4, maxFS4 := 0, 0
	for id := range cnt4 {
		ol := f.dictOL[first4+id]
		maxFS4 = max(maxFS4, int(ol&0xffff))
		maxFrag4 = max(maxFrag4, int(ol>>16))
	}
	if maxFrag4 > 79 || maxFS4+80 > fragsLen {
		plan.fastID = 0
		return localSkel
	}
	plan.ops[4].extra = 1
	packAt := localSkel
	var offs [5]uint16
	specs := [5]struct {
		op     int
		stride int
	}{{0, 16}, {1, 16}, {4, 80}, {6, 32}, {7, 32}}
	for i, sp := range specs {
		var ok bool
		offs[i], packAt, ok = f.packCompiledDictAlignedOff(d, &plan.ops[sp.op], sp.stride, packAt)
		if !ok {
			plan.fastID = 0
			return localSkel
		}
	}
	for i, sp := range specs {
		plan.ops[sp.op].staticOff = offs[i]
	}
	bitsAt := f.bitsUsed
	bitCols := [8]int{0, 1, 4, 5, 6, 7, 8, 9}
	var bitOffs [8]uint16
	for bi, idx := range bitCols {
		op := &plan.ops[idx]
		w := int(op.width)
		if w == 0 {
			bitOffs[bi] = 0
			continue
		}
		dlen := len(op.data)
		if dlen*8 < shapeRows*w || bitsAt+dlen > scanBitsBytes {
			plan.fastID = 0
			return localSkel
		}
		bitOffs[bi] = uint16(bitsAt)
		copy(f.bitsBuf[bitsAt:bitsAt+dlen], op.data)
		clear(f.bitsBuf[bitsAt+dlen : bitsAt+dlen+8])
		bitsAt += dlen + 8
	}
	f.bitsUsed = bitsAt
	plan.safeOrd = int32(shapeRows)
	var flags uint8
	if plan.ops[2].step == 1 {
		flags |= 1
	}
	if plan.ops[1].mask >= uint64(plan.ops[1].dCount) || plan.ops[6].mask >= uint64(plan.ops[6].dCount) {
		flags |= 2
	}
	plan.f10 = scanFast10{
		w0: plan.ops[0].width, w1: plan.ops[1].width,
		w4: plan.ops[4].width, w5: plan.ops[5].width,
		w6: plan.ops[6].width, w7: plan.ops[7].width,
		w8: plan.ops[8].width, w9: plan.ops[9].width,
		l2: plan.ops[2].staticLen, l3: plan.ops[3].staticLen,
		l5: plan.ops[5].staticLen, l8: plan.ops[8].staticLen,
		sfx3: byte(plan.ops[3].extraOff), flags: flags,
		dCount1: plan.ops[1].dCount, dCount6: plan.ops[6].dCount, tailOff: plan.tailOff,
		b0: bitOffs[0], b1: bitOffs[1], b4: bitOffs[2], b5: bitOffs[3],
		b6: bitOffs[4], b7: bitOffs[5], b8: bitOffs[6], b9: bitOffs[7],
		s0: offs[0], s1: offs[1], s2: plan.ops[2].staticOff, s3: plan.ops[3].staticOff,
		s4: offs[2], s5: plan.ops[5].staticOff, s6: offs[3], s7: offs[4],
		s8: plan.ops[8].staticOff, s9: plan.ops[9].staticOff,
		m0: uint16(plan.ops[0].mask), m1: uint16(plan.ops[1].mask),
		m4: uint16(plan.ops[4].mask), m6: uint16(plan.ops[6].mask),
		m7: uint16(plan.ops[7].mask), m9: uint16(plan.ops[9].mask),
		m5: uint32(plan.ops[5].mask), m8: uint32(plan.ops[8].mask),
		base5: int32(plan.ops[5].base), base8: int32(plan.ops[8].base),
		base2: plan.ops[2].base, step2: plan.ops[2].step,
	}
	return packAt
}

func (f *CompactPrimaryScanFast) compileExtShape(
	d *CompactPrimaryScanDecoder,
	shape int,
	eOps []scanExtHole,
	tail []byte,
	refNeed uint16,
	skelUsed int,
) int {
	holes := len(eOps)
	if holes > scanSkeletonMaxHoles || len(tail) > 32 {
		return skelUsed
	}
	var lastRef [scanSkeletonMaxHoles]int8
	shapeRows := int(d.shapeRows[shape])
	if !validateExtHoles(eOps, shapeRows, int(d.leafRows), &lastRef) {
		return skelUsed
	}
	var plan scanCompiledPlan
	plan.shapeRows, plan.safeOrd = int32(shapeRows), int32(shapeRows)
	if len(tail) == 1 {
		plan.tailLen, plan.tailByte = 1, tail[0]
	} else if len(tail) > 1 {
		if skelUsed+32 > len(f.skelBuf) {
			return skelUsed
		}
		copy(f.skelBuf[skelUsed:skelUsed+32], tail)
		plan.tailOff, plan.tailLen = uint16(skelUsed), uint16(len(tail))
		skelUsed += 32
	}
	localSkel, fragsLen, outOps := skelUsed, len(d.fragments), 0
	for h := 0; h < holes; {
		e := &eOps[h]
		switch e.kind {
		case scanExtDictFrag:
			if lim := safeBitOrdinalLimit(len(e.data), int(e.width)); lim < plan.safeOrd {
				plan.safeOrd = lim
			}
			if fusedOp, endH, nextSkel, fused := f.tryFuseCrossFDChain(d, eOps, &lastRef, h, localSkel); fused {
				plan.ops[outOps] = fusedOp
				outOps++
				localSkel = nextSkel
				h = endH + 1
				continue
			}
			if refNeed&(1<<uint(h)) != 0 {
				plan.ops[outOps] = scanCompiledOp{
					kind: cmpOpDictRef, width: e.width, dFirst: e.dFirst, dCount: e.dCount,
					extra: uint16(h), mask: e.mask, data: e.data,
				}
			} else {
				first, cnt := int(e.dFirst), int(e.dCount)
				maxFrag, maxFS := 0, 0
				for id := range cnt {
					ol := f.dictOL[first+id]
					maxFS = max(maxFS, int(ol&0xffff))
					maxFrag = max(maxFrag, int(ol>>16))
				}
				stride, opKind := dictBucketOp(maxFrag, e.pad&4 != 0 && e.width != 0, false)
				if stride == 0 || maxFS+stride > fragsLen {
					opKind = cmpOpDictVar
				}
				plan.ops[outOps] = scanCompiledOp{
					kind: opKind, width: e.width, dFirst: e.dFirst, dCount: e.dCount,
					mask: e.mask, data: e.data,
				}
			}
			outOps++
			h++
		case scanExtFOR, scanExtDate:
			if lim := safeBitOrdinalLimit(len(e.data), int(e.width)); lim < plan.safeOrd {
				plan.safeOrd = lim
			}
			if localSkel+32 > len(f.skelBuf) {
				return skelUsed
			}
			sLen := copy(f.skelBuf[localSkel:localSkel+32], e.static)
			opKind := cmpOpFOR
			if e.kind == scanExtFOR {
				if e.base >= 0 && e.base+int64(e.mask) >= e.base {
					if e.base+int64(e.mask) < 1000 {
						opKind = cmpOpFOR1000
					} else if e.base+int64(e.mask) < 1_000_000 {
						opKind = cmpOpFORUint6
					}
				}
			} else {
				opKind = cmpOpDate
				if e.base >= 694020 && e.base+int64(e.mask) < 767009 {
					opKind = cmpOpDate1900
				}
			}
			plan.ops[outOps] = scanCompiledOp{
				kind: opKind, width: e.width, staticLen: uint8(sLen), staticOff: uint16(localSkel),
				mask: e.mask, base: e.base, data: e.data,
			}
			localSkel += 32
			outOps++
			h++
		case scanExtRankAffine, scanExtPrefixIntLinear:
			if localSkel+32 > len(f.skelBuf) {
				return skelUsed
			}
			sLen := copy(f.skelBuf[localSkel:localSkel+32], e.static)
			sLen += copy(f.skelBuf[localSkel+sLen:localSkel+32], e.prefix)
			opKind := cmpOpPrefixIntLinear
			if e.kind == scanExtRankAffine {
				opKind = cmpOpRankAffine
				if e.pad != 0 && e.width == 8 {
					opKind = cmpOpRankAffinePad8
				}
			} else if e.pad != 0 && e.width == 8 {
				opKind = cmpOpPrefixIntLinearPad8
			}
			var sfxLen, sfxByte uint16
			if len(e.suffix) == 1 {
				sfxLen, sfxByte = 1, uint16(e.suffix[0])
			}
			plan.ops[outOps] = scanCompiledOp{
				kind: opKind, staticLen: uint8(sLen), staticOff: uint16(localSkel),
				extra: sfxLen, extraOff: sfxByte, base: e.base, step: e.step,
			}
			localSkel += 32
			outOps++
			h++
		case scanExtCrossFD:
			var opKind uint8
			switch e.pad {
			case 1:
				opKind = cmpOpCrossFD16
			case 2:
				opKind = cmpOpCrossFD32
			case 3:
				opKind = cmpOpCrossFD64
			default:
				return skelUsed
			}
			plan.ops[outOps] = scanCompiledOp{
				kind: opKind, width: e.width, staticOff: e.alphaBase, dFirst: e.dFirst,
				dCount: uint16(e.step), extra: uint16(e.mask), data: e.data, aux: e.suffix,
			}
			outOps++
			h++
		}
	}
	plan.opCount = uint8(outOps)
	localSkel = f.tryCompileShape10(d, &plan, shapeRows, localSkel, fragsLen)
	f.extCompiled[shape] = plan
	if shape+1 > int(f.compiledUsed) {
		f.compiledUsed = uint8(shape + 1)
	}
	f.extCompiledMask |= 1 << uint(shape)
	return localSkel
}

const scanSkeletonMask = scanSkeletonBytes - 1

//go:noinline
func writeCanonicalUint6Overflow(buf *[512]byte, p int, v uint64) int {
	return min(writeCanonicalUint6Fast(buf[p:], v), 6)
}

func emitCompiledShape10F32(
	out []byte,
	pos int,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
) (int, bool) {
	if len(out) < pos+512 {
		return pos, false
	}
	n, ok := emitCompiledShape10F32Buf((*[512]byte)(out[pos:]), plan, row, ordinal, skel, bits)
	if !ok {
		return pos, false
	}
	return pos + n, true
}

func emitCompiledShape10F32Buf(
	buf *[512]byte,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
) (int, bool) {
	return emitCompiledShape10Buf(buf, plan, row, ordinal, skel, bits, false)
}

func emitCompiledShape10F64(
	out []byte,
	pos int,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
) (int, bool) {
	if len(out) < pos+512 {
		return pos, false
	}
	n, ok := emitCompiledShape10F64Buf((*[512]byte)(out[pos:]), plan, row, ordinal, skel, bits)
	if !ok {
		return pos, false
	}
	return pos + n, true
}

func emitCompiledShape10F64Buf(
	buf *[512]byte,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
) (int, bool) {
	return emitCompiledShape10Buf(buf, plan, row, ordinal, skel, bits, true)
}

func emitCompiledShape10Buf(
	buf *[512]byte,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
	wideTail bool,
) (int, bool) {
	f := &plan.f10

	// Issue independent fixed-array bit-reads from the 2-cache-line plan header.
	bp0 := ordinal * int(f.w0)
	bp1 := ordinal * int(f.w1)
	bp4 := ordinal * int(f.w4)
	bp5 := ordinal * int(f.w5)
	bp6 := ordinal * int(f.w6)
	bp7 := ordinal * int(f.w7)
	bp8 := ordinal * int(f.w8)
	bp9 := ordinal * int(f.w9)
	id0 := int((binary.LittleEndian.Uint16(bits[(uint(f.b0)+uint(bp0>>3))&scanBitsMask:]) >> uint(bp0&7)) & f.m0)
	id1 := int((binary.LittleEndian.Uint16(bits[(uint(f.b1)+uint(bp1>>3))&scanBitsMask:]) >> uint(bp1&7)) & f.m1)
	id4 := int((binary.LittleEndian.Uint16(bits[(uint(f.b4)+uint(bp4>>3))&scanBitsMask:]) >> uint(bp4&7)) & f.m4)
	off5 := (binary.LittleEndian.Uint64(bits[(uint(f.b5)+uint(bp5>>3))&scanBitsMask:]) >> uint(bp5&7)) & uint64(f.m5)
	id6 := int((binary.LittleEndian.Uint16(bits[(uint(f.b6)+uint(bp6>>3))&scanBitsMask:]) >> uint(bp6&7)) & f.m6)
	id7 := int((binary.LittleEndian.Uint16(bits[(uint(f.b7)+uint(bp7>>3))&scanBitsMask:]) >> uint(bp7&7)) & f.m7)
	off8 := (binary.LittleEndian.Uint64(bits[(uint(f.b8)+uint(bp8>>3))&scanBitsMask:]) >> uint(bp8&7)) & uint64(f.m8)
	id9 := int((binary.LittleEndian.Uint16(bits[(uint(f.b9)+uint(bp9>>3))&scanBitsMask:]) >> uint(bp9&7)) & f.m9)
	if f.flags&2 != 0 && (id1 >= int(f.dCount1) || id6 >= int(f.dCount6)) {
		return 0, false
	}

	// 0: aligned dict16 exact (always at offset 0)
	e0 := (*[16]byte)(skel[(uint(f.s0)+(uint(id0)<<4))&scanSkeletonMask:])
	*(*[16]byte)(buf[0:]) = *e0
	p := int(e0[15]) & 15

	// 1: aligned dict16
	e1 := (*[16]byte)(skel[(uint(f.s1)+(uint(id1)<<4))&scanSkeletonMask:])
	*(*[16]byte)(buf[p:]) = *e1
	p += int(e1[15]) & 15

	// 2: rankAffine — build digits once in register id64 (zero STLF stall).
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s2)&scanSkeletonMask:])
	p += int(f.l2) & 15
	v2 := uint64(f.base2 + f.step2*int64(row))
	var id64 uint64
	var idLen int
	if v2 < 1000 {
		p2 := canonicalDigits1000[v2]
		idLen = int(p2>>24) & 3
		id64 = uint64(p2 & 0x00ffffff)
	} else {
		q2 := (v2 * 274877907) >> 38
		p2 := canonicalDigits1000[q2]
		n2 := int(p2>>24) & 3
		id64 = uint64(p2&0x00ffffff) | uint64(canonicalDigits1000Pad3[v2-q2*1000])<<(uint(n2)<<3)
		idLen = n2 + 3
	}
	idLen = min(idLen, 6)
	binary.LittleEndian.PutUint64(buf[p:], id64)
	p += idLen
	p &= 127

	// 3: rankAffine (guaranteed equal to op2) — reuse register id64 + fuse suffix byte.
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s3)&scanSkeletonMask:])
	p += int(f.l3) & 15
	binary.LittleEndian.PutUint64(buf[p:], id64|uint64(f.sfx3)<<(uint(idLen)<<3))
	p += idLen + 1
	p &= 127

	// 4: aligned dict80 exact (zero stride switch)
	e4 := (*[80]byte)(skel[(uint(f.s4)+uint(id4)*80)&scanSkeletonMask:])
	b4 := (*[80]byte)(buf[p:])
	*(*[64]byte)(b4[:64]) = *(*[64]byte)(e4[:64])
	*(*[16]byte)(b4[64:80]) = *(*[16]byte)(e4[64:80])
	p += int(e4[79]) & 127
	p &= 255

	// 5: date1900 inline
	*(*[32]byte)(buf[p:]) = *(*[32]byte)(skel[uint(f.s5)&scanSkeletonMask:])
	p += int(f.l5) & 31
	d := uint64(f.base5 + int32(off5) - 694020)
	cycle := (d * 2939745) >> 32
	packed := compactDateTail6[d-cycle*1461]
	yr := compactDateYearPrefix[cycle*4+(packed>>56)]
	binary.LittleEndian.PutUint64(buf[p:], yr|packed<<40)
	binary.LittleEndian.PutUint32(buf[p+8:], uint32(packed>>24))
	p += 12

	// 6: aligned dict32
	e6 := (*[32]byte)(skel[(uint(f.s6)+(uint(id6)<<5))&scanSkeletonMask:])
	*(*[32]byte)(buf[p:]) = *e6
	p += int(e6[31]) & 31

	// 7: aligned dict32 exact
	e7 := (*[32]byte)(skel[(uint(f.s7)+(uint(id7)<<5))&scanSkeletonMask:])
	*(*[32]byte)(buf[p:]) = *e7
	p += int(e7[31]) & 31

	// 8: FOR uint6 inline (fast < 1000 path; >= 1000 outlined so hot path stays compact)
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s8)&scanSkeletonMask:])
	p += int(f.l8) & 15
	val8 := uint64(f.base8 + int32(off8))
	if val8 < 1000 {
		pDigits := canonicalDigits1000[val8]
		binary.LittleEndian.PutUint32(buf[p:], pDigits)
		p += int(pDigits>>24) & 3
	} else {
		p += writeCanonicalUint6Overflow(buf, p, val8)
	}

	// 9: fused dict32 or dict64 exact (max p+64+2 <= 344 < 512)
	if wideTail {
		e9 := (*[65]byte)(skel[(uint(f.s9)+(uint(id9)<<6))&scanSkeletonMask:])
		*(*[64]byte)(buf[p:]) = *(*[64]byte)(e9[1:65])
		p += int(e9[0]) & 63
	} else {
		e9 := (*[33]byte)(skel[(uint(f.s9)+(uint(id9)<<5))&scanSkeletonMask:])
		*(*[32]byte)(buf[p:]) = *(*[32]byte)(e9[1:33])
		p += int(e9[0]) & 31
	}

	// tail (2 bytes)
	binary.LittleEndian.PutUint16(buf[p:], binary.LittleEndian.Uint16(skel[uint(f.tailOff)&scanSkeletonMask:]))
	return p + 2, true
}

func copyFixedFrag(dst, src []byte, stride int) {
	switch stride {
	case 16:
		*(*[16]byte)(dst) = *(*[16]byte)(src)
	case 32:
		*(*[32]byte)(dst) = *(*[32]byte)(src)
	case 64:
		*(*[64]byte)(dst) = *(*[64]byte)(src)
	default:
		*(*[64]byte)(dst) = *(*[64]byte)(src)
		*(*[64]byte)(dst[64:]) = *(*[64]byte)(src[64:])
	}
}

func readOpBits(op *scanCompiledOp, ordinal int) uint64 {
	if op.width == 0 {
		return 0
	}
	bitPos := ordinal * int(op.width)
	return (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
}

func (f *CompactPrimaryScanFast) emitCompiledRowFast(
	out []byte,
	pos int,
	plan *scanCompiledPlan,
	row, ordinal int,
	dictOL []uint32,
	frags, skel []byte,
) (int, bool) {
	ops := plan.ops[:plan.opCount]
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case cmpOpDict16Exact, cmpOpDict32Exact, cmpOpDict64Exact, cmpOpDict128Exact:
			id := int(readOpBits(op, ordinal))
			ol := dictOL[int(op.dFirst)+id]
			copyFixedFrag(out[pos:], frags[ol&0xffff:], 16<<uint(op.kind-cmpOpDict16Exact))
			pos += int(ol >> 16)
		case cmpOpDict16, cmpOpDict32, cmpOpDict64, cmpOpDict128:
			id := int(readOpBits(op, ordinal))
			if op.width != 0 && id >= int(op.dCount) {
				return pos, false
			}
			ol := dictOL[int(op.dFirst)+id]
			copyFixedFrag(out[pos:], frags[ol&0xffff:], 16<<uint(op.kind-cmpOpDict16))
			pos += int(ol >> 16)
		case cmpOpFusedDict16Exact, cmpOpFusedDict32Exact, cmpOpFusedDict64Exact, cmpOpFusedDict128Exact:
			stride := 16 << uint(op.kind-cmpOpFusedDict16Exact)
			p := int(op.staticOff) + int(readOpBits(op, ordinal))*stride
			copyFixedFrag(out[pos:], skel[p+1:], stride)
			pos += int(skel[p])
		case cmpOpFusedDict16, cmpOpFusedDict32, cmpOpFusedDict64, cmpOpFusedDict128:
			id := int(readOpBits(op, ordinal))
			if op.width != 0 && id >= int(op.dCount) {
				return pos, false
			}
			stride := 16 << uint(op.kind-cmpOpFusedDict16)
			p := int(op.staticOff) + id*stride
			copyFixedFrag(out[pos:], skel[p+1:], stride)
			pos += int(skel[p])
		case cmpOpDictVar:
			id := int(readOpBits(op, ordinal))
			if op.width != 0 && id >= int(op.dCount) {
				return pos, false
			}
			ol := dictOL[int(op.dFirst)+id]
			fs, fl := int(ol&0xffff), int(ol>>16)
			pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
		case cmpOpDictRef:
			id := int(readOpBits(op, ordinal))
			if op.width != 0 && id >= int(op.dCount) {
				return pos, false
			}
			f.refDict[op.extra] = uint32(id)
			ol := dictOL[int(op.dFirst)+id]
			fs, fl := int(ol&0xffff), int(ol>>16)
			if fl <= 16 && fs+16 <= len(frags) {
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
				pos += fl
			} else if fl <= 32 && fs+32 <= len(frags) {
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
				pos += fl
			} else {
				pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
			}
		case cmpOpFOR, cmpOpFOR1000, cmpOpFORUint6:
			offset := readOpBits(op, ordinal)
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			val := op.base + int64(offset)
			switch op.kind {
			case cmpOpFOR:
				pos += writeCanonicalIntFast(out[pos:], val)
			case cmpOpFOR1000:
				pDigits := canonicalDigits1000[val]
				binary.LittleEndian.PutUint32(out[pos:], pDigits)
				pos += int(pDigits >> 24)
			default:
				pos += writeCanonicalUint6Fast(out[pos:], uint64(val))
			}
		case cmpOpDate, cmpOpDate1900:
			offset := readOpBits(op, ordinal)
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			if op.kind == cmpOpDate {
				writeCompactDate12Fast(out[pos:], int32(op.base)+int32(offset))
			} else {
				d := uint64(int32(op.base) + int32(offset) - 694020)
				cycle := (d * 2939745) >> 32
				packed := compactDateTail6[d-cycle*1461]
				yr := compactDateYearPrefix[cycle*4+(packed>>56)]
				binary.LittleEndian.PutUint64(out[pos:], yr|packed<<40)
				binary.LittleEndian.PutUint32(out[pos+8:], uint32(packed>>24))
			}
			pos += 12
		case cmpOpRankAffine, cmpOpRankAffinePad8, cmpOpPrefixIntLinear, cmpOpPrefixIntLinearPad8:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			idx := ordinal
			if op.kind == cmpOpRankAffine || op.kind == cmpOpRankAffinePad8 {
				idx = row
			}
			val := op.base + op.step*int64(idx)
			if op.kind == cmpOpRankAffinePad8 || op.kind == cmpOpPrefixIntLinearPad8 {
				writeFixedUint8Fast(out[pos:], uint32(val))
				pos += 8
			} else {
				pos += writeCanonicalUint6Fast(out[pos:], uint64(val))
			}
			if op.extra == 1 {
				out[pos] = byte(op.extraOff)
				pos++
			}
		case cmpOpCrossFD16, cmpOpCrossFD32, cmpOpCrossFD64:
			excCount := int(op.dCount)
			mapWidth := int(op.width)
			var bID int
			foundExc := false
			if excCount != 0 {
				stride := 2 + mapWidth
				if off, hit := scanBinarySearchExc16(op.data, stride, excCount, ordinal); hit {
					bID = readCrossFDMapID(op.data[off+2:], 0, mapWidth)
					foundExc = true
				}
			}
			if !foundExc {
				refID := int(f.refDict[op.dFirst])
				if refID >= int(op.extra) {
					return pos, false
				}
				bID = readCrossFDMapID(op.aux, refID, mapWidth)
			}
			stride := 16 << uint(op.kind-cmpOpCrossFD16)
			p := int(op.staticOff) + bID*stride
			copyFixedFrag(out[pos:], skel[p+1:], stride)
			pos += int(skel[p])
		}
	}
	if plan.tailLen == 1 {
		out[pos] = plan.tailByte
		pos++
	} else if plan.tailLen == 2 {
		binary.LittleEndian.PutUint16(out[pos:], binary.LittleEndian.Uint16(skel[plan.tailOff:]))
		pos += 2
	} else if plan.tailLen != 0 {
		*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[plan.tailOff:])
		pos += int(plan.tailLen)
	}
	return pos, true
}
