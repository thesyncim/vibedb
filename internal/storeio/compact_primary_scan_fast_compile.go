package storeio

import "encoding/binary"

// packCompiledDictAligned copies a dictionary op's fragments into aligned
// fixed-stride slots inside f.skelBuf (payload at +0, length at +stride-1).
// Returns the slice covering [0, cnt*stride) and the updated skelUsed offset.
func (f *CompactPrimaryScanFast) packCompiledDictAligned(
	d *CompactPrimaryScanDecoder,
	op *scanCompiledOp,
	stride, skelUsed int,
) ([]byte, int, bool) {
	// Align base to 16 bytes for clean SIMD/pair loads.
	base := (skelUsed + 15) &^ 15
	cnt := int(op.dCount)
	total := cnt * stride
	if cnt == 0 || base+total > len(f.skelBuf) {
		return nil, skelUsed, false
	}
	first := int(op.dFirst)
	frags := d.fragments[:]
	maxLen := stride - 1
	for id := range cnt {
		ol := f.dictOL[first+id]
		fs, fl := int(ol&0xffff), int(ol>>16)
		if fl > maxLen || fs+fl > len(frags) {
			return nil, skelUsed, false
		}
		p := base + id*stride
		clear(f.skelBuf[p : p+stride])
		copy(f.skelBuf[p:p+fl], frags[fs:fs+fl])
		f.skelBuf[p+maxLen] = byte(fl)
	}
	return f.skelBuf[base : base+total : base+total], base + total, true
}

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

func (f *CompactPrimaryScanFast) compileExtShape(
	d *CompactPrimaryScanDecoder,
	shape int,
	eOps []scanExtHole,
	tail []byte,
	refNeed uint16,
	skelUsed int,
) int {
	holes := len(eOps)
	if holes > scanSkeletonMaxHoles {
		return skelUsed
	}
	// Pre-validate holes and track the last hole index referencing each hole.
	var lastRef [scanSkeletonMaxHoles]int8
	for i := range holes {
		lastRef[i] = -1
	}
	shapeRows := int(d.shapeRows[shape])
	leafRows := int(d.leafRows)
	dateLimit := int64(compactDaysBeforeYear(10_000))
	for h := range holes {
		e := &eOps[h]
		switch e.kind {
		case scanExtDictFrag:
		case scanExtFOR:
			if len(e.static) >= 32 {
				return skelUsed
			}
		case scanExtDate:
			if len(e.static) > 32 || e.base < 0 || e.base+int64(e.mask) >= dateLimit || e.base < -1<<30 {
				return skelUsed
			}
		case scanExtRankAffine:
			if len(e.static)+len(e.prefix) > 32 || len(e.suffix) > 1 {
				return skelUsed
			}
			maxIdx := int64(max(leafRows-1, 0))
			endVal := e.base + e.step*maxIdx
			if e.pad != 0 && e.width == 8 {
				if e.base < 0 || e.base >= 100_000_000 || endVal < 0 || endVal >= 100_000_000 {
					return skelUsed
				}
			} else if !affineNoPad(e.pad, e.width, e.base, endVal) {
				return skelUsed
			}
		case scanExtPrefixIntLinear:
			if len(e.static)+len(e.prefix) > 32 || len(e.suffix) > 1 {
				return skelUsed
			}
			maxIdx := int64(max(shapeRows-1, 0))
			endVal := e.base + e.step*maxIdx
			if e.pad != 0 && e.width == 8 {
				if e.base < 0 || e.base >= 100_000_000 || endVal < 0 || endVal >= 100_000_000 {
					return skelUsed
				}
			} else if !affineNoPad(e.pad, e.width, e.base, endVal) {
				return skelUsed
			}
		case scanExtCrossFD:
			if e.pad == 0 || (e.width != 1 && e.width != 2) {
				return skelUsed
			}
			refHole := int(e.dFirst)
			if refHole >= h || refHole >= holes {
				return skelUsed
			}
			if int8(h) > lastRef[refHole] {
				lastRef[refHole] = int8(h)
			}
			refDictCount := int(e.mask)
			excCount := int(e.step)
			mapWidth := int(e.width)
			mapData := e.suffix
			dCount := int(e.dCount)
			for rID := range refDictCount {
				var bID int
				if mapWidth == 1 {
					bID = int(mapData[rID])
				} else {
					bID = int(binary.LittleEndian.Uint16(mapData[rID*2:]))
				}
				if bID >= dCount {
					return skelUsed
				}
			}
			if excCount != 0 {
				stride := 2 + mapWidth
				if excCount*stride > len(e.data) {
					return skelUsed
				}
				for ex := range excCount {
					var bID int
					if mapWidth == 1 {
						bID = int(e.data[ex*stride+2])
					} else {
						bID = int(binary.LittleEndian.Uint16(e.data[ex*stride+2:]))
					}
					if bID >= dCount {
						return skelUsed
					}
				}
			}
		default:
			return skelUsed
		}
	}
	if len(tail) > 32 {
		return skelUsed
	}

	var plan scanCompiledPlan
	plan.shapeRows = int32(shapeRows)
	plan.safeOrd = int32(shapeRows)
	if len(tail) == 1 {
		plan.tailLen = 1
		plan.tailByte = tail[0]
	} else if len(tail) > 1 {
		if skelUsed+32 > len(f.skelBuf) {
			return skelUsed
		}
		copy(f.skelBuf[skelUsed:skelUsed+32], tail)
		plan.tailOff = uint16(skelUsed)
		plan.tailLen = uint16(len(tail))
		skelUsed += 32
	}

	localSkel := skelUsed
	fragsLen := len(d.fragments)
	outOps := 0
	for h := 0; h < holes; {
		e := &eOps[h]
		switch e.kind {
		case scanExtDictFrag:
			if lim := safeBitOrdinalLimit(len(e.data), int(e.width)); lim < plan.safeOrd {
				plan.safeOrd = lim
			}
			// Try to fuse consecutive zero-exception CrossFD holes referencing
			// this dict chain into a single fixed-stride entry table in skelBuf.
			endH := h
			for next := h + 1; next < holes; next++ {
				ce := &eOps[next]
				if ce.kind != scanExtCrossFD || ce.step != 0 || int(ce.dFirst) < h || int(ce.dFirst) >= next {
					break
				}
				endH = next
			}
			if endH > h && int(e.dCount) <= 64 {
				// Confirm no hole strictly after endH references anything in [h..endH].
				canFuse := true
				for r := h; r <= endH; r++ {
					if int(lastRef[r]) > endH {
						canFuse = false
						break
					}
				}
				cnt := int(e.dCount)
				first := int(e.dFirst)
				maxComb := 0
				if canFuse {
					var chainID [scanSkeletonMaxHoles]int
					for id := range cnt {
						chainID[0] = id
						ol := f.dictOL[first+id]
						total := int(ol >> 16)
						for sub := h + 1; sub <= endH; sub++ {
							ce := &eOps[sub]
							rID := chainID[int(ce.dFirst)-h]
							if rID >= int(ce.mask) {
								canFuse = false
								break
							}
							var bID int
							if ce.width == 1 {
								bID = int(ce.suffix[rID])
							} else {
								bID = int(binary.LittleEndian.Uint16(ce.suffix[rID*2:]))
							}
							chainID[sub-h] = bID
							dStart := 0
							if bID != 0 {
								dStart = int(binary.LittleEndian.Uint16(ce.alpha[(bID-1)*2:]))
							}
							dEnd := int(binary.LittleEndian.Uint16(ce.alpha[bID*2:]))
							if dEnd < dStart || dEnd > len(ce.prefix) {
								canFuse = false
								break
							}
							total += len(ce.static) + (dEnd - dStart)
						}
						if !canFuse {
							break
						}
						if total > maxComb {
							maxComb = total
						}
					}
				}
				if canFuse {
					var stride int
					var opKind uint8
					exact := e.pad&4 != 0 && e.width != 0
					switch {
					case maxComb <= 15:
						stride = 16
						if exact {
							opKind = cmpOpFusedDict16Exact
						} else {
							opKind = cmpOpFusedDict16
						}
					case maxComb <= 31:
						stride = 32
						if exact {
							opKind = cmpOpFusedDict32Exact
						} else {
							opKind = cmpOpFusedDict32
						}
					case maxComb <= 63:
						stride = 64
						if exact {
							opKind = cmpOpFusedDict64Exact
						} else {
							opKind = cmpOpFusedDict64
						}
					case maxComb <= 127:
						stride = 128
						if exact {
							opKind = cmpOpFusedDict128Exact
						} else {
							opKind = cmpOpFusedDict128
						}
					}
					if stride != 0 && localSkel+cnt*stride+1 <= len(f.skelBuf) {
						base := localSkel
						var chainID [scanSkeletonMaxHoles]int
						for id := range cnt {
							chainID[0] = id
							p := base + id*stride
							ol := f.dictOL[first+id]
							fs, fl := int(ol&0xffff), int(ol>>16)
							el := copy(f.skelBuf[p+1:p+stride], d.fragments[fs:fs+fl])
							for sub := h + 1; sub <= endH; sub++ {
								ce := &eOps[sub]
								rID := chainID[int(ce.dFirst)-h]
								var bID int
								if ce.width == 1 {
									bID = int(ce.suffix[rID])
								} else {
									bID = int(binary.LittleEndian.Uint16(ce.suffix[rID*2:]))
								}
								chainID[sub-h] = bID
								dStart := 0
								if bID != 0 {
									dStart = int(binary.LittleEndian.Uint16(ce.alpha[(bID-1)*2:]))
								}
								dEnd := int(binary.LittleEndian.Uint16(ce.alpha[bID*2:]))
								el += copy(f.skelBuf[p+1+el:p+stride], ce.static)
								el += copy(f.skelBuf[p+1+el:p+stride], ce.prefix[dStart:dEnd])
							}
							f.skelBuf[p] = byte(el)
						}
						localSkel = base + cnt*stride
						plan.ops[outOps] = scanCompiledOp{
							kind:      opKind,
							width:     e.width,
							staticOff: uint16(base),
							dCount:    e.dCount,
							mask:      e.mask,
							data:      e.data,
						}
						outOps++
						h = endH + 1
						continue
					}
				}
			}

			if refNeed&(1<<uint(h)) != 0 {
				plan.ops[outOps] = scanCompiledOp{
					kind:   cmpOpDictRef,
					width:  e.width,
					dFirst: e.dFirst,
					dCount: e.dCount,
					extra:  uint16(h),
					mask:   e.mask,
					data:   e.data,
				}
				outOps++
				h++
				continue
			}
			first := int(e.dFirst)
			cnt := int(e.dCount)
			maxFrag := 0
			maxFS := 0
			for id := range cnt {
				ol := f.dictOL[first+id]
				fs, fl := int(ol&0xffff), int(ol>>16)
				if fl > maxFrag {
					maxFrag = fl
				}
				if fs > maxFS {
					maxFS = fs
				}
			}
			exact := e.pad&4 != 0 && e.width != 0
			var opKind uint8
			switch {
			case maxFrag <= 16 && maxFS+16 <= fragsLen:
				if exact {
					opKind = cmpOpDict16Exact
				} else {
					opKind = cmpOpDict16
				}
			case maxFrag <= 32 && maxFS+32 <= fragsLen:
				if exact {
					opKind = cmpOpDict32Exact
				} else {
					opKind = cmpOpDict32
				}
			case maxFrag <= 64 && maxFS+64 <= fragsLen:
				if exact {
					opKind = cmpOpDict64Exact
				} else {
					opKind = cmpOpDict64
				}
			case maxFrag <= 128 && maxFS+128 <= fragsLen:
				if exact {
					opKind = cmpOpDict128Exact
				} else {
					opKind = cmpOpDict128
				}
			default:
				opKind = cmpOpDictVar
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:   opKind,
				width:  e.width,
				dFirst: e.dFirst,
				dCount: e.dCount,
				mask:   e.mask,
				data:   e.data,
			}
			outOps++
			h++
		case scanExtFOR:
			if lim := safeBitOrdinalLimit(len(e.data), int(e.width)); lim < plan.safeOrd {
				plan.safeOrd = lim
			}
			if localSkel+32 > len(f.skelBuf) {
				return skelUsed
			}
			sLen := copy(f.skelBuf[localSkel:localSkel+32], e.static)
			opKind := cmpOpFOR
			if e.base >= 0 {
				if e.base+int64(e.mask) < 1000 && e.base+int64(e.mask) >= e.base {
					opKind = cmpOpFOR1000
				} else if e.base+int64(e.mask) < 1_000_000 && e.base+int64(e.mask) >= e.base {
					opKind = cmpOpFORUint6
				}
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:      opKind,
				width:     e.width,
				staticLen: uint8(sLen),
				staticOff: uint16(localSkel),
				mask:      e.mask,
				base:      e.base,
				data:      e.data,
			}
			localSkel += 32
			outOps++
			h++
		case scanExtDate:
			if lim := safeBitOrdinalLimit(len(e.data), int(e.width)); lim < plan.safeOrd {
				plan.safeOrd = lim
			}
			if localSkel+32 > len(f.skelBuf) {
				return skelUsed
			}
			sLen := copy(f.skelBuf[localSkel:localSkel+32], e.static)
			opKind := cmpOpDate
			if e.base >= 694020 && e.base+int64(e.mask) < 767009 {
				opKind = cmpOpDate1900
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:      opKind,
				width:     e.width,
				staticLen: uint8(sLen),
				staticOff: uint16(localSkel),
				mask:      e.mask,
				base:      e.base,
				data:      e.data,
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
			var opKind uint8
			if e.kind == scanExtRankAffine {
				if e.pad != 0 && e.width == 8 {
					opKind = cmpOpRankAffinePad8
				} else {
					opKind = cmpOpRankAffine
				}
			} else {
				if e.pad != 0 && e.width == 8 {
					opKind = cmpOpPrefixIntLinearPad8
				} else {
					opKind = cmpOpPrefixIntLinear
				}
			}
			var sfxLen, sfxByte uint16
			if len(e.suffix) == 1 {
				sfxLen = 1
				sfxByte = uint16(e.suffix[0])
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:      opKind,
				staticLen: uint8(sLen),
				staticOff: uint16(localSkel),
				extra:     sfxLen,
				extraOff:  sfxByte,
				base:      e.base,
				step:      e.step,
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
				kind:      opKind,
				width:     e.width,
				staticOff: e.alphaBase,
				dFirst:    e.dFirst,
				dCount:    uint16(e.step),
				extra:     uint16(e.mask),
				data:      e.data,
				aux:       e.suffix,
			}
			outOps++
			h++
		}
	}
	plan.opCount = uint8(outOps)
	if outOps == 10 && plan.tailLen == 2 &&
		plan.ops[0].kind == cmpOpDict16Exact && plan.ops[0].width > 0 && plan.ops[0].width <= 8 &&
		plan.ops[1].kind == cmpOpDict16 && plan.ops[1].width > 0 && plan.ops[1].width <= 8 &&
		plan.ops[2].kind == cmpOpRankAffine && plan.ops[2].staticLen < 16 && plan.ops[2].extra == 0 &&
		plan.ops[3].kind == cmpOpRankAffine && plan.ops[3].staticLen < 16 && plan.ops[3].extra == 1 &&
		plan.ops[3].base == plan.ops[2].base && plan.ops[3].step == plan.ops[2].step &&
		plan.ops[4].kind == cmpOpDict128Exact && plan.ops[4].width > 0 && plan.ops[4].width <= 8 &&
		plan.ops[5].kind == cmpOpDate1900 && plan.ops[5].width <= 32 && plan.ops[5].staticLen < 32 &&
		plan.ops[6].kind == cmpOpDict32 && plan.ops[6].width > 0 && plan.ops[6].width <= 8 &&
		plan.ops[7].kind == cmpOpDict32Exact && plan.ops[7].width > 0 && plan.ops[7].width <= 8 &&
		(plan.ops[8].kind == cmpOpFOR1000 || plan.ops[8].kind == cmpOpFORUint6) && plan.ops[8].width != 0 && plan.ops[8].width <= 32 && plan.ops[8].staticLen < 16 {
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
		if plan.fastID != 0 {
			// Check whether op4 fits in stride 80 (true for standard shapes)
			// so the fast emitter executes straight-line with zero stride switch.
			first4 := int(plan.ops[4].dFirst)
			cnt4 := int(plan.ops[4].dCount)
			maxFrag4, maxFS4 := 0, 0
			for id := range cnt4 {
				ol := f.dictOL[first4+id]
				fs, fl := int(ol&0xffff), int(ol>>16)
				if fl > maxFrag4 {
					maxFrag4 = fl
				}
				if fs > maxFS4 {
					maxFS4 = fs
				}
			}
			if maxFrag4 > 79 || maxFS4+80 > fragsLen {
				plan.fastID = 0
			} else {
				plan.ops[4].extra = 1
				stride4 := 80
				// Pack ops 0, 1, 4, 6, 7 into aligned fixed-stride tables in
				// skelBuf so the fast emitter reads fixed-array slots with zero
				// slice headers and zero bounds checks.
				packAt := localSkel
				var ok0, ok1, ok4, ok6, ok7 bool
				var off0, off1, off4, off6, off7 uint16
				off0, packAt, ok0 = f.packCompiledDictAlignedOff(d, &plan.ops[0], 16, packAt)
				if ok0 {
					off1, packAt, ok1 = f.packCompiledDictAlignedOff(d, &plan.ops[1], 16, packAt)
				}
				if ok1 {
					off4, packAt, ok4 = f.packCompiledDictAlignedOff(d, &plan.ops[4], stride4, packAt)
				}
				if ok4 {
					off6, packAt, ok6 = f.packCompiledDictAlignedOff(d, &plan.ops[6], 32, packAt)
				}
				if ok6 {
					off7, packAt, ok7 = f.packCompiledDictAlignedOff(d, &plan.ops[7], 32, packAt)
				}
				if ok7 {
					plan.ops[0].staticOff = off0
					plan.ops[1].staticOff = off1
					plan.ops[4].staticOff = off4
					plan.ops[6].staticOff = off6
					plan.ops[7].staticOff = off7
					localSkel = packAt
					// Copy the 8 bit-packed columns into f.bitsBuf with 8 zero-pad
					// bytes each so emitCompiledShape10* reads directly from a
					// fixed-size array with zero slice headers, zero Spectre
					// reslice math, zero bounds checks, and zero appendExtRow tail
					// fallbacks when columns cover all shapeRows.
					bitsAt := f.bitsUsed
					bitsOK := true
					bitCols := [8]int{0, 1, 4, 5, 6, 7, 8, 9}
					var bitOffs [8]uint16
					fullBits := true
					for bi, idx := range bitCols {
						op := &plan.ops[idx]
						w := int(op.width)
						if w == 0 {
							// Point at reserved zero bytes f.bitsBuf[0:8].
							bitOffs[bi] = 0
							continue
						}
						dlen := len(op.data)
						if dlen*8 < shapeRows*w {
							fullBits = false
						}
						if bitsAt+dlen > scanBitsBytes {
							bitsOK = false
							break
						}
						bitOffs[bi] = uint16(bitsAt)
						copy(f.bitsBuf[bitsAt:bitsAt+dlen], op.data)
						clear(f.bitsBuf[bitsAt+dlen : bitsAt+dlen+8])
						bitsAt += dlen + 8
					}
					if bitsOK && fullBits {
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
							sfx3:    byte(plan.ops[3].extraOff),
							flags:   flags,
							dCount1: plan.ops[1].dCount,
							dCount6: plan.ops[6].dCount,
							tailOff: plan.tailOff,
							b0:      bitOffs[0], b1: bitOffs[1], b4: bitOffs[2], b5: bitOffs[3],
							b6: bitOffs[4], b7: bitOffs[5], b8: bitOffs[6], b9: bitOffs[7],
							s0: off0, s1: off1, s2: plan.ops[2].staticOff, s3: plan.ops[3].staticOff,
							s4: off4, s5: plan.ops[5].staticOff, s6: off6, s7: off7,
							s8: plan.ops[8].staticOff, s9: plan.ops[9].staticOff,
							m0: uint16(plan.ops[0].mask), m1: uint16(plan.ops[1].mask),
							m4: uint16(plan.ops[4].mask), m6: uint16(plan.ops[6].mask),
							m7: uint16(plan.ops[7].mask), m9: uint16(plan.ops[9].mask),
							m5: uint32(plan.ops[5].mask), m8: uint32(plan.ops[8].mask),
							base5: int32(plan.ops[5].base),
							base8: int32(plan.ops[8].base),
							base2: plan.ops[2].base,
							step2: plan.ops[2].step,
						}
					} else {
						plan.fastID = 0
					}
				} else {
					plan.fastID = 0
				}
			}
		}
	}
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

	// 9: fused dict32 exact (max p before op9 <= 278, so p+32+2 <= 312 < 512)
	e9 := (*[33]byte)(skel[(uint(f.s9)+(uint(id9)<<5))&scanSkeletonMask:])
	*(*[32]byte)(buf[p:]) = *(*[32]byte)(e9[1:33])
	p += int(e9[0]) & 31

	// tail (2 bytes)
	binary.LittleEndian.PutUint16(buf[p:], binary.LittleEndian.Uint16(skel[uint(f.tailOff)&scanSkeletonMask:]))
	return p + 2, true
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

	// 9: fused dict64 exact (max p before op9 <= 278, so p+64+2 <= 344 < 512)
	e9 := (*[65]byte)(skel[(uint(f.s9)+(uint(id9)<<6))&scanSkeletonMask:])
	*(*[64]byte)(buf[p:]) = *(*[64]byte)(e9[1:65])
	p += int(e9[0]) & 63

	// tail (2 bytes)
	binary.LittleEndian.PutUint16(buf[p:], binary.LittleEndian.Uint16(skel[uint(f.tailOff)&scanSkeletonMask:]))
	return p + 2, true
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
		case cmpOpDict16Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			ol := dictOL[int(op.dFirst)+id]
			*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict32Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			ol := dictOL[int(op.dFirst)+id]
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict64Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			ol := dictOL[int(op.dFirst)+id]
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict128Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			ol := dictOL[int(op.dFirst)+id]
			fs := int(ol & 0xffff)
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(frags[fs:])
			*(*[64]byte)(out[pos+64:]) = *(*[64]byte)(frags[fs+64:])
			pos += int(ol >> 16)
		case cmpOpDict16:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict32:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict64:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict128:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			fs := int(ol & 0xffff)
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(frags[fs:])
			*(*[64]byte)(out[pos+64:]) = *(*[64]byte)(frags[fs+64:])
			pos += int(ol >> 16)
		case cmpOpFusedDict16Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			p := int(op.staticOff) + id*16
			*(*[16]byte)(out[pos:]) = *(*[16]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict32Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			p := int(op.staticOff) + id*32
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict64Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			p := int(op.staticOff) + id*64
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict128Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			p := int(op.staticOff) + id*128
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
			*(*[64]byte)(out[pos+64:]) = *(*[64]byte)(skel[p+65:])
			pos += int(skel[p])
		case cmpOpFusedDict16:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			p := int(op.staticOff) + id*16
			*(*[16]byte)(out[pos:]) = *(*[16]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict32:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			p := int(op.staticOff) + id*32
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict64:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			p := int(op.staticOff) + id*64
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict128:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			p := int(op.staticOff) + id*128
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
			*(*[64]byte)(out[pos+64:]) = *(*[64]byte)(skel[p+65:])
			pos += int(skel[p])
		case cmpOpDictVar:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			fs, fl := int(ol&0xffff), int(ol>>16)
			pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
		case cmpOpDictRef:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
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
		case cmpOpFOR:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pos += writeCanonicalIntFast(out[pos:], op.base+int64(offset))
		case cmpOpFOR1000:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pDigits := canonicalDigits1000[op.base+int64(offset)]
			binary.LittleEndian.PutUint32(out[pos:], pDigits)
			pos += int(pDigits >> 24)
		case cmpOpFORUint6:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pos += writeCanonicalUint6Fast(out[pos:], uint64(op.base+int64(offset)))
		case cmpOpDate:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			writeCompactDate12Fast(out[pos:], int32(op.base)+int32(offset))
			pos += 12
		case cmpOpDate1900:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			d := uint64(int32(op.base) + int32(offset) - 694020)
			cycle := (d * 2939745) >> 32
			packed := compactDateTail6[d-cycle*1461]
			yr := compactDateYearPrefix[cycle*4+(packed>>56)]
			binary.LittleEndian.PutUint64(out[pos:], yr|packed<<40)
			binary.LittleEndian.PutUint32(out[pos+8:], uint32(packed>>24))
			pos += 12
		case cmpOpRankAffine:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pos += writeCanonicalUint6Fast(out[pos:], uint64(op.base+op.step*int64(row)))
			if op.extra == 1 {
				out[pos] = byte(op.extraOff)
				pos++
			}
		case cmpOpRankAffinePad8:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			writeFixedUint8Fast(out[pos:], uint32(op.base+op.step*int64(row)))
			pos += 8
			if op.extra == 1 {
				out[pos] = byte(op.extraOff)
				pos++
			}
		case cmpOpPrefixIntLinear:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pos += writeCanonicalUint6Fast(out[pos:], uint64(op.base+op.step*int64(ordinal)))
			if op.extra == 1 {
				out[pos] = byte(op.extraOff)
				pos++
			}
		case cmpOpPrefixIntLinearPad8:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			writeFixedUint8Fast(out[pos:], uint32(op.base+op.step*int64(ordinal)))
			pos += 8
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
					if mapWidth == 1 {
						bID = int(op.data[off+2])
					} else {
						bID = int(binary.LittleEndian.Uint16(op.data[off+2:]))
					}
					foundExc = true
				}
			}
			if !foundExc {
				refID := int(f.refDict[op.dFirst])
				if refID >= int(op.extra) {
					return pos, false
				}
				if mapWidth == 1 {
					bID = int(op.aux[refID])
				} else {
					bID = int(binary.LittleEndian.Uint16(op.aux[refID*2:]))
				}
			}
			switch op.kind {
			case cmpOpCrossFD16:
				p := int(op.staticOff) + bID*16
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(skel[p+1:])
				pos += int(skel[p])
			case cmpOpCrossFD32:
				p := int(op.staticOff) + bID*32
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[p+1:])
				pos += int(skel[p])
			default:
				p := int(op.staticOff) + bID*64
				*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
				pos += int(skel[p])
			}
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
