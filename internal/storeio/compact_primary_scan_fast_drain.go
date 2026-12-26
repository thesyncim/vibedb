package storeio

import (
	"encoding/binary"
	"strconv"
)

// drainLeaf drains rows [startRow, limit) of a zero-overflow compact leaf using
// inline shape decoding, block-batched shape ordinals, pre-rendered fixed-offset
// skeleton blits when eligible, packed dictOL lookups, and canonicalDigits1000.
func (f *CompactPrimaryScanFast) drainLeaf(
	d *CompactPrimaryScanDecoder,
	dst []byte,
	v *CompactPrimaryStripeView,
	bucket BucketID,
	startRow, limit int,
	fn func(key, value []byte) error,
) ([]byte, int, bool, error) {
	if f == nil || d == nil || v == nil || startRow >= limit {
		return dst, startRow, true, nil
	}
	if d.prepared && d.bucket == bucket &&
		d.generation == v.header.Generation && startRow <= d.lastRow {
		d.prepared = false
		f.prepared = false
	}
	d.prepare(v, bucket)
	f.prepare(d, v, bucket)
	if !d.supported || !f.keyArith || f.maxRowBytes == 0 ||
		startRow != d.keyState.next || limit > d.key.count || limit > int(d.leafRows) ||
		v.shapeCount > len(f.shapeSeen) {
		return dst, startRow, false, nil
	}
	firstKey := d.keyBase + int64(startRow)*d.keyStep
	lastKey := d.keyBase + int64(limit-1)*d.keyStep
	keyDigits := int(d.keyWidth)
	keyCap := int64(100_000_000)
	if keyDigits == 9 {
		keyCap = 1_000_000_000
	}
	if firstKey < 0 || lastKey < 0 || firstKey >= keyCap || lastKey >= keyCap {
		return dst, startRow, false, nil
	}
	extMask := f.extMask
	for s := range v.shapeCount {
		if d.shapeMaxRow[s] == 0 && (s >= 64 || extMask&(1<<uint(s)) == 0) {
			return dst, startRow, false, nil
		}
	}
	kp := d.keyPrefix
	ks := d.keySuffix
	kpLen := len(kp)
	ksLen := len(ks)
	keyEnd := kpLen + keyDigits + ksLen
	need := keyEnd + max(f.maxRowBytes+128, 512)
	if cap(dst) < need {
		dst = make([]byte, need)
	}
	out := dst[:need]
	shapeCount := v.shapeCount
	shapeWidth := v.shapeWidth
	shapeCodes := v.shapeCodes
	rankTable := v.rankTable
	frags := d.fragments[:]
	fragsLen := len(frags)
	dictOL := f.dictOL[:]
	dateLimit := int32(compactDaysBeforeYear(10_000))
	fixedMask := f.fixedMask
	extCompiledMask := f.extCompiledMask
	skel := f.skelBuf[:]
	keyVal := firstKey
	keyStep := d.keyStep
	row := startRow
	singleShape := shapeCount == 1
	fastShape2 := shapeWidth == 2
	shapeMask := uint64(1<<uint(shapeWidth)) - 1
	var rankBase [compactPrimaryScanShapes]uint16

	// Hoist constant key prefix and suffix once per leaf; fn receives a
	// read-only borrowed slice and only out[kpLen:kpLen+keyDigits] varies.
	switch kpLen {
	case 0:
	case 4:
		binary.LittleEndian.PutUint32(out, binary.LittleEndian.Uint32(kp))
	case 12:
		binary.LittleEndian.PutUint64(out, binary.LittleEndian.Uint64(kp))
		binary.LittleEndian.PutUint32(out[8:], binary.LittleEndian.Uint32(kp[8:]))
	default:
		scanCopyFast(out, kp)
	}
	if ksLen != 0 {
		scanCopyFast(out[kpLen+keyDigits:], ks)
	}

	if singleShape && fixedMask&1 == 0 && extCompiledMask&1 != 0 && limit <= int(d.shapeRows[0]) {
		plan := &f.extCompiled[0]
		safeLimit := limit
		if int(plan.safeOrd) < safeLimit {
			safeLimit = int(plan.safeOrd)
		}
		if keyDigits == 8 {
			for row+4 <= safeLimit {
				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
				pos, ok := f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++
			}
		} else {
			for row+4 <= safeLimit {
				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
				pos, ok := f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++
			}
		}
	}

	// Fast path for multi-shape leaves with shapeWidth==2, shapeCount<=4,
	// keyDigits==8, and every shape compiled to straight-line fastID in {1, 2}.
	if !singleShape && fixedMask == 0 && fastShape2 && shapeCount <= 4 && keyDigits == 8 {
		allFast10 := true
		for s := range shapeCount {
			if s >= scanCompiledMaxShapes || extCompiledMask&(1<<uint(s)) == 0 {
				allFast10 = false
				break
			}
			fid := f.extCompiled[s].fastID
			if fid != 1 && fid != 2 {
				allFast10 = false
				break
			}
		}
		if allFast10 {
			var nextOrd [4]int
			var safeOrds [4]int
			var shapeLim [4]int
			for s := range shapeCount {
				safeOrds[s] = int(f.extCompiled[s].safeOrd)
				shapeLim[s] = int(d.shapeRows[s])
			}
			fastKeyStep1 := keyStep == 1
			lastDigit := byte('0' + uint32(keyVal)%10)
			hasValBuf := len(out) >= keyEnd+512
			if fastKeyStep1 {
				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
			}
			keySlice := out[:keyEnd:keyEnd]
			valSlice := out[keyEnd:]
			for row < limit {
				block := row >> 6
				blockEnd := (block + 1) << 6
				if blockEnd > limit {
					blockEnd = limit
				}
				rtOff := block * shapeCount * 2
				for s := range shapeCount {
					nextOrd[s] = int(binary.LittleEndian.Uint16(rankTable[rtOff+s*2:]))
				}
				for at := block << 6; at < row; at++ {
					ps := int((shapeCodes[at>>2] >> uint((at&3)<<1)) & 3)
					if ps >= shapeCount {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
					nextOrd[ps]++
				}
				for row < blockEnd {
					if hasValBuf && fastKeyStep1 && row&3 == 0 && row+4 <= blockEnd && row != startRow && lastDigit <= '6' {
						valBuf := (*[512]byte)(valSlice)
						sc := shapeCodes[row>>2]
						s0 := int(sc & 3)
						s1 := int((sc >> 2) & 3)
						s2 := int((sc >> 4) & 3)
						s3 := int((sc >> 6) & 3)
						if s0 < shapeCount && s1 < shapeCount && s2 < shapeCount && s3 < shapeCount {
							o0 := nextOrd[s0]
							if o0 < safeOrds[s0] {
								nextOrd[s0] = o0 + 1
								o1 := nextOrd[s1]
								if o1 < safeOrds[s1] {
									nextOrd[s1] = o1 + 1
									o2 := nextOrd[s2]
									if o2 < safeOrds[s2] {
										nextOrd[s2] = o2 + 1
										o3 := nextOrd[s3]
										if o3 < safeOrds[s3] {
											nextOrd[s3] = o3 + 1

											// Row 0
											lastDigit++
											out[kpLen+7] = lastDigit
											p0 := &f.extCompiled[s0]
											var n0 int
											var ok0 bool
											if p0.fastID == 1 {
												n0, ok0 = emitCompiledShape10F32Buf(valBuf, p0, row, o0, &f.skelBuf, &f.bitsBuf)
											} else {
												n0, ok0 = emitCompiledShape10F64Buf(valBuf, p0, row, o0, &f.skelBuf, &f.bitsBuf)
											}
											if !ok0 {
												d.keyState.next = row
												d.lastRow = row - 1
												return out, row, false, nil
											}
											keyVal++
											if err := fn(keySlice, valSlice[:n0]); err != nil {
												d.keyState.value = keyVal - 1
												d.keyState.next = row + 1
												d.lastRow = row
												return out, row + 1, true, err
											}
											row++

											// Row 1
											lastDigit++
											out[kpLen+7] = lastDigit
											p1 := &f.extCompiled[s1]
											var n1 int
											var ok1 bool
											if p1.fastID == 1 {
												n1, ok1 = emitCompiledShape10F32Buf(valBuf, p1, row, o1, &f.skelBuf, &f.bitsBuf)
											} else {
												n1, ok1 = emitCompiledShape10F64Buf(valBuf, p1, row, o1, &f.skelBuf, &f.bitsBuf)
											}
											if !ok1 {
												d.keyState.next = row
												d.lastRow = row - 1
												return out, row, false, nil
											}
											keyVal++
											if err := fn(keySlice, valSlice[:n1]); err != nil {
												d.keyState.value = keyVal - 1
												d.keyState.next = row + 1
												d.lastRow = row
												return out, row + 1, true, err
											}
											row++

											// Row 2
											lastDigit++
											out[kpLen+7] = lastDigit
											p2 := &f.extCompiled[s2]
											var n2 int
											var ok2 bool
											if p2.fastID == 1 {
												n2, ok2 = emitCompiledShape10F32Buf(valBuf, p2, row, o2, &f.skelBuf, &f.bitsBuf)
											} else {
												n2, ok2 = emitCompiledShape10F64Buf(valBuf, p2, row, o2, &f.skelBuf, &f.bitsBuf)
											}
											if !ok2 {
												d.keyState.next = row
												d.lastRow = row - 1
												return out, row, false, nil
											}
											keyVal++
											if err := fn(keySlice, valSlice[:n2]); err != nil {
												d.keyState.value = keyVal - 1
												d.keyState.next = row + 1
												d.lastRow = row
												return out, row + 1, true, err
											}
											row++

											// Row 3
											lastDigit++
											out[kpLen+7] = lastDigit
											p3 := &f.extCompiled[s3]
											var n3 int
											var ok3 bool
											if p3.fastID == 1 {
												n3, ok3 = emitCompiledShape10F32Buf(valBuf, p3, row, o3, &f.skelBuf, &f.bitsBuf)
											} else {
												n3, ok3 = emitCompiledShape10F64Buf(valBuf, p3, row, o3, &f.skelBuf, &f.bitsBuf)
											}
											if !ok3 {
												d.keyState.next = row
												d.lastRow = row - 1
												return out, row, false, nil
											}
											keyVal++
											if err := fn(keySlice, valSlice[:n3]); err != nil {
												d.keyState.value = keyVal - 1
												d.keyState.next = row + 1
												d.lastRow = row
												return out, row + 1, true, err
											}
											row++
											continue
										}
										nextOrd[s2] = o2
									}
									nextOrd[s1] = o1
								}
								nextOrd[s0] = o0
							}
						}
					}
					shape := int((shapeCodes[row>>2] >> uint((row&3)<<1)) & 3)
					if shape >= shapeCount {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
					ordinal := nextOrd[shape]
					if ordinal >= shapeLim[shape] {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
					nextOrd[shape] = ordinal + 1
					if fastKeyStep1 {
						if row != startRow {
							if lastDigit < '9' {
								lastDigit++
								out[kpLen+7] = lastDigit
							} else {
								writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
								lastDigit = '0'
							}
						}
					} else {
						writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
					}
					var pos int
					var okCmp bool
					if ordinal >= safeOrds[shape] {
						out, pos, okCmp = f.appendExtRow(d, out, keyEnd, shape, row, ordinal, dictOL, frags, dateLimit)
						if okCmp {
							keySlice = out[:keyEnd:keyEnd]
							valSlice = out[keyEnd:]
							hasValBuf = len(out) >= keyEnd+512
						}
					} else {
						plan := &f.extCompiled[shape]
						if hasValBuf {
							valBuf := (*[512]byte)(valSlice)
							var n int
							if plan.fastID == 1 {
								n, okCmp = emitCompiledShape10F32Buf(valBuf, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
							} else {
								n, okCmp = emitCompiledShape10F64Buf(valBuf, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
							}
							pos = keyEnd + n
						} else if plan.fastID == 1 {
							pos, okCmp = emitCompiledShape10F32(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
						} else {
							pos, okCmp = emitCompiledShape10F64(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
						}
					}
					if !okCmp {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
					keyVal += keyStep
					if err := fn(keySlice, out[keyEnd:pos]); err != nil {
						d.keyState.value = keyVal - keyStep
						d.keyState.next = row + 1
						d.lastRow = row
						return out, row + 1, true, err
					}
					row++
				}
			}
			d.keyState.value = keyVal - keyStep
			d.keyState.next = row
			d.lastRow = row - 1
			return out, row, true, nil
		}
	}

	for row < limit {
		block := row >> 6
		blockEnd := (block + 1) << 6
		if blockEnd > limit {
			blockEnd = limit
		}
		if !singleShape {
			clear(f.shapeSeen[:shapeCount])
			for at := block << 6; at < row; at++ {
				var ps int
				if fastShape2 {
					ps = int((shapeCodes[at>>2] >> uint((at&3)<<1)) & 3)
				} else {
					ps = int(compactReadBits(shapeCodes, at*shapeWidth, shapeWidth) & shapeMask)
				}
				if ps >= shapeCount {
					d.keyState.next = row
					d.lastRow = row - 1
					return out, row, false, nil
				}
				f.shapeSeen[ps]++
			}
			rtOff := block * shapeCount * 2
			for s := range shapeCount {
				rankBase[s] = binary.LittleEndian.Uint16(rankTable[rtOff+s*2:])
			}
		}
		for ; row < blockEnd; row++ {
			var shape, ordinal int
			if singleShape {
				shape, ordinal = 0, row
			} else {
				if fastShape2 {
					shape = int((shapeCodes[row>>2] >> uint((row&3)<<1)) & 3)
				} else {
					shape = int(compactReadBits(shapeCodes, row*shapeWidth, shapeWidth) & shapeMask)
				}
				if shape >= shapeCount {
					d.keyState.next = row
					d.lastRow = row - 1
					return out, row, false, nil
				}
				seen := f.shapeSeen[shape]
				f.shapeSeen[shape] = seen + 1
				ordinal = int(rankBase[shape]) + int(seen)
			}
			if ordinal >= int(d.shapeRows[shape]) {
				d.keyState.next = row
				d.lastRow = row - 1
				return out, row, false, nil
			}

			if keyDigits == 8 {
				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
			} else {
				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
			}

			var pos int
			if shape < 64 && fixedMask&(1<<uint(shape)) != 0 {
				so := int(f.skelOff[shape])
				sl := int(f.skelLen[shape])
				valBuf := out[keyEnd : keyEnd+sl]
				scanCopyFast(valBuf, f.skelBuf[so:so+sl])
				opsBase := shape * scanSkeletonMaxHoles
				fOps := f.fixedOps[opsBase : opsBase+int(f.fixedHoles[shape])]
				for i := range fOps {
					op := &fOps[i]
					switch op.kind {
					case scanHoleDictFrag16, scanHoleDictFrag32, scanHoleDictFrag:
						id := 0
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
							} else {
								rawID, ok := scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
								id = int(rawID)
							}
						}
						if id >= int(op.dCount) {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						ol := dictOL[int(op.dFirst)+id]
						fs, fl := int(ol&0xffff), int(ol>>16)
						scanCopyFast(valBuf[op.off:int(op.off)+fl], frags[fs:fs+fl])
					case scanHoleDate:
						var offset uint64
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
							} else {
								var ok bool
								offset, ok = scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
							}
						}
						day := int32(op.base) + int32(offset)
						if day < 0 || day >= dateLimit {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						writeCompactDate12Fast(valBuf[op.off:], day)
					case scanHoleRankAffine:
						value := op.base + op.step*int64(row)
						if value < 0 || value >= 100_000_000 {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						writeFixedUint8Fast(valBuf[op.off:], uint32(value))
					case scanExtPrefixIntLinear:
						value := op.base + op.step*int64(ordinal)
						if value < 0 || value >= 100_000_000 {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						writeFixedUint8Fast(valBuf[op.off:], uint32(value))
					}
				}
				pos = keyEnd + sl
			} else if shape < scanCompiledMaxShapes && extCompiledMask&(1<<uint(shape)) != 0 {
				plan := &f.extCompiled[shape]
				if ordinal < int(plan.safeOrd) {
					var okCmp bool
					switch plan.fastID {
					case 1:
						pos, okCmp = emitCompiledShape10F32(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
					case 2:
						pos, okCmp = emitCompiledShape10F64(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
					default:
						pos, okCmp = f.emitCompiledRowFast(out, keyEnd, plan, row, ordinal, dictOL, frags, skel)
					}
					if !okCmp {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
				} else {
					var okExt bool
					out, pos, okExt = f.appendExtRow(d, out, keyEnd, shape, row, ordinal, dictOL, frags, dateLimit)
					if !okExt {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
				}
			} else if shape < 64 && extMask&(1<<uint(shape)) != 0 {
				var okExt bool
				out, pos, okExt = f.appendExtRow(d, out, keyEnd, shape, row, ordinal, dictOL, frags, dateLimit)
				if !okExt {
					d.keyState.next = row
					d.lastRow = row - 1
					return out, row, false, nil
				}
			} else {
				meta := &d.shapes[shape]
				holes := int(meta.holes)
				ops := d.holeOps[meta.first : int(meta.first)+holes]
				static := meta.static
				pos = keyEnd
				for i := range ops {
					op := &ops[i]
					switch op.kind {
					case scanHoleDictFrag16:
						id := 0
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
							} else {
								rawID, ok := scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
								id = int(rawID)
							}
						}
						if id >= int(op.dCount) {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						ol := dictOL[int(op.dFirst)+id]
						fs, fl := int(ol&0xffff), int(ol>>16)
						if fs+16 <= fragsLen {
							*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
							pos += fl
						} else {
							pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
						}
					case scanHoleDictFrag32:
						id := 0
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
							} else {
								rawID, ok := scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
								id = int(rawID)
							}
						}
						if id >= int(op.dCount) {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						ol := dictOL[int(op.dFirst)+id]
						fs, fl := int(ol&0xffff), int(ol>>16)
						if fs+32 <= fragsLen {
							*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
							pos += fl
						} else {
							pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
						}
					case scanHoleDictFrag:
						id := 0
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
							} else {
								rawID, ok := scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
								id = int(rawID)
							}
						}
						if id >= int(op.dCount) {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						ol := dictOL[int(op.dFirst)+id]
						fs, fl := int(ol&0xffff), int(ol>>16)
						if fl > 32 && fl <= 128 {
							pos += scanBlitLarge(out[pos:], frags[fs:fs+fl])
						} else {
							pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
						}
					case scanHoleRankAffine:
						value := op.base + op.step*int64(row)
						if value < 0 {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						if len(op.data) != 0 {
							pos += scanCopyFast(out[pos:], op.data)
						}
						pos += scanCopyFast(out[pos:], op.prefix)
						digits := pos
						if op.pad != 0 && op.width == 8 && value < 100_000_000 {
							writeFixedUint8Fast(out[pos:], uint32(value))
							pos += 8
						} else if value < 1_000_000 {
							pos += writeCanonicalUint6Fast(out[pos:], uint64(value))
						} else {
							pos = len(strconv.AppendUint(out[:pos], uint64(value), 10))
						}
						if op.pad != 0 && op.width != 8 {
							width := int(op.width)
							n := pos - digits
							if n > width {
								d.keyState.next = row
								d.lastRow = row - 1
								return out, row, false, nil
							}
							if n < width {
								gap := width - n
								copy(out[digits+gap:pos+gap], out[digits:pos])
								for at := digits; at < digits+gap; at++ {
									out[at] = '0'
								}
								pos += gap
							}
						}
						if len(op.suffix) == 1 {
							out[pos] = op.suffix[0]
							pos++
						} else if len(op.suffix) != 0 {
							pos += scanCopyFast(out[pos:], op.suffix)
						}
					case scanHoleFOR:
						var offset uint64
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
							} else {
								var ok bool
								offset, ok = scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
							}
						}
						pos += scanCopyFast(out[pos:], op.prefix)
						pos += writeCanonicalIntFast(out[pos:], op.base+int64(offset))
					case scanHoleDate:
						var offset uint64
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
							} else {
								var ok bool
								offset, ok = scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
							}
						}
						pos += scanCopyFast(out[pos:], op.prefix)
						day := int32(op.base) + int32(offset)
						if day >= 0 && day < dateLimit {
							writeCompactDate12Fast(out[pos:], day)
							pos += 12
						} else {
							tmp := appendCompactDateArithmetic(out[:pos], day)
							if len(tmp) > len(out) {
								out = tmp
							}
							pos = len(tmp)
						}
					default:
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
				}
				tailStart := uint32(0)
				if holes != 0 {
					tailStart = meta.ends[holes-1]
				}
				pos += scanCopyFast(out[pos:], static[tailStart:meta.ends[holes]])
			}

			keyVal += keyStep
			if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
				d.keyState.value = keyVal - keyStep
				d.keyState.next = row + 1
				d.lastRow = row
				return out, row + 1, true, err
			}
		}
	}
	d.keyState.value = keyVal - keyStep
	d.keyState.next = row
	d.lastRow = row - 1
	return out, row, true, nil
}

func growScanFastOut(out []byte, need int) []byte {
	if need <= len(out) {
		return out
	}
	if need <= cap(out) {
		return out[:need]
	}
	grown := make([]byte, need, max(cap(out)*2, need))
	copy(grown, out)
	return grown
}
