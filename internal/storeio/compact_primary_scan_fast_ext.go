package storeio

import "encoding/binary"

func (f *CompactPrimaryScanFast) appendExtRow(
	d *CompactPrimaryScanDecoder,
	out []byte,
	pos, shape, row, ordinal int,
	dictOL []uint32,
	frags []byte,
	dateLimit int32,
) ([]byte, int, bool) {
	meta := &d.shapes[shape]
	holes := int(meta.holes)
	firstStream := int(meta.first)
	eOps := f.extOps[firstStream : firstStream+holes]
	refNeed := f.extRefNeed[shape]
	hasDyn := shape < 64 && f.extDynMask&(1<<uint(shape)) != 0
	for i := range eOps {
		op := &eOps[i]
		switch op.kind {
		case scanExtDictFrag:
			id := 0
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
				} else {
					rawID, ok := scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out, pos, false
					}
					id = int(rawID)
				}
			}
			if op.pad&4 == 0 && id >= int(op.dCount) {
				return out, pos, false
			}
			if refNeed&(1<<uint(i)) != 0 {
				f.refDict[i] = uint32(id)
			}
			ol := dictOL[int(op.dFirst)+id]
			fs, fl := int(ol&0xffff), int(ol>>16)
			if hasDyn && pos+fl+32 > len(out) {
				out = growScanFastOut(out, pos+fl+32)
			}
			switch op.pad & 3 {
			case 1:
				if fs+16 <= len(frags) {
					*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
					pos += fl
					continue
				}
			case 2:
				if fs+32 <= len(frags) {
					*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
					pos += fl
					continue
				}
			}
			if fl <= 16 && fs+16 <= len(frags) {
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
				pos += fl
			} else if fl <= 32 && fs+32 <= len(frags) {
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
				pos += fl
			} else {
				pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
			}
		case scanExtRankAffine, scanExtPrefixIntLinear:
			idx := int64(ordinal)
			if op.kind == scanExtRankAffine {
				idx = int64(row)
			}
			value := op.base + op.step*idx
			if value < 0 {
				return out, pos, false
			}
			if hasDyn {
				padMax := 20
				if op.pad != 0 && int(op.width) > padMax {
					padMax = int(op.width)
				}
				if need := pos + len(op.static) + len(op.prefix) + padMax + len(op.suffix) + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			if len(op.prefix) != 0 {
				pos += scanCopyTiny(out[pos:], op.prefix)
			}
			var okPad bool
			pos, okPad = scanAppendPaddedUint(out, pos, value, op.pad, op.width)
			if !okPad {
				return out, pos, false
			}
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanExtPrefixIntPacked, scanExtPrefixIntRestart:
			st := &f.extState[firstStream+i]
			if !st.decodeDeltaRestartStep(op.data, 2, ordinal, op.kind == scanExtPrefixIntPacked) || st.value < 0 {
				return out, pos, false
			}
			if hasDyn {
				padMax := 20
				if op.pad != 0 && int(op.width) > padMax {
					padMax = int(op.width)
				}
				if need := pos + len(op.static) + len(op.prefix) + padMax + len(op.suffix) + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			if len(op.prefix) != 0 {
				pos += scanCopyTiny(out[pos:], op.prefix)
			}
			var okPad bool
			pos, okPad = scanAppendPaddedUint(out, pos, st.value, op.pad, op.width)
			if !okPad {
				return out, pos, false
			}
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanExtDelta, scanExtDeltaPack:
			st := &f.extState[firstStream+i]
			if !st.decodeDeltaRestartStep(op.data, 0, ordinal, op.kind == scanExtDeltaPack) {
				return out, pos, false
			}
			if refNeed&(1<<uint(i)) != 0 {
				f.refInt[i] = st.value
			}
			if hasDyn {
				if need := pos + len(op.static) + 21 + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			pos += writeCanonicalIntFast(out[pos:], st.value)
		case scanExtFOR:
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
						return out, pos, false
					}
				}
			}
			val := op.base + int64(offset)
			if refNeed&(1<<uint(i)) != 0 {
				f.refInt[i] = val
			}
			if hasDyn {
				if need := pos + len(op.static) + 21 + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			pos += writeCanonicalIntFast(out[pos:], val)
		case scanExtDate:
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
						return out, pos, false
					}
				}
			}
			if hasDyn {
				if need := pos + len(op.static) + 12 + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			day := int32(op.base) + int32(offset)
			if refNeed&(1<<uint(i)) != 0 {
				f.refInt[i] = int64(day)
			}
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
		case scanExtAlphabet:
			st := &f.extState[firstStream+i]
			if ordinal != st.next {
				return out, pos, false
			}
			if ordinal%compactStreamRestart == 0 {
				block := ordinal / compactStreamRestart
				st.cursor = int(binary.LittleEndian.Uint32(op.data[block*4:]))
				base, n, ok := readCompactUvarint(op.data[st.cursor:])
				if !ok {
					return out, pos, false
				}
				st.value = int64(base)
				st.cursor += n
				if st.cursor >= len(op.data) {
					return out, pos, false
				}
				st.width = int(op.data[st.cursor])
				st.cursor++
				rows := min(compactStreamRestart, int(d.shapeRows[shape])-block*compactStreamRestart)
				lengthBytes := (rows*st.width + 7) / 8
				if lengthBytes > len(op.data)-st.cursor {
					return out, pos, false
				}
				st.lengthBit = st.cursor * 8
				st.bit = (st.cursor + lengthBytes) * 8
			}
			var deltaLen uint64
			if w := st.width; w != 0 {
				byteAt := st.lengthBit >> 3
				shift := st.lengthBit & 7
				if byteAt+8 <= len(op.data) && shift+w <= 64 {
					deltaLen = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(shift)) & ((uint64(1) << uint(w)) - 1)
				} else {
					deltaLen = compactReadBits(op.data, st.lengthBit, w)
				}
			}
			length := int(uint64(st.value) + deltaLen)
			st.lengthBit += st.width
			if length < 0 || length > CommonPrimaryLeafMaxExtentBytes {
				return out, pos, false
			}
			endBit := st.bit + length*int(op.width)
			if endBit > len(op.data)*8 {
				return out, pos, false
			}
			if need := pos + len(op.static) + len(op.prefix) + length + len(op.suffix) + 32; need > len(out) {
				out = growScanFastOut(out, need)
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			if len(op.prefix) != 0 {
				pos += scanCopyTiny(out[pos:], op.prefix)
			}
			if op.width == 0 {
				ch := op.alpha[0]
				for c := range length {
					out[pos+c] = ch
				}
				pos += length
			} else {
				width := int(op.width)
				mask := op.mask
				bit := st.bit
				alpha := op.alpha
				alphaLen := len(alpha)
				data := op.data
				dataLen := len(data)
				char := 0
				if length >= 32 && op.alphaBase != 0 {
					var ok bool
					char, ok = compactScanAlphabetSIMD(out[pos:pos+length], data, bit, width, alphaLen, byte(op.alphaBase-1))
					if !ok {
						return out, pos, false
					}
					bit += char * width
				}
				if op.alphaBase != 0 {
					base := byte(op.alphaBase - 1)
					for char+8 <= length && bit>>3+8 <= dataLen {
						packed := binary.LittleEndian.Uint64(data[bit>>3:]) >> uint(bit&7)
						if width == 5 {
							codes := compactSpreadAlphabet5(packed)
							if (codes+uint64(128-alphaLen)*0x0101010101010101)&0x8080808080808080 != 0 {
								return out, pos, false
							}
							binary.LittleEndian.PutUint64(out[pos+char:], codes+uint64(base)*0x0101010101010101)
							char += 8
							bit += 40
							continue
						}
						a := int(packed & mask)
						b := int(packed >> uint(width) & mask)
						c := int(packed >> uint(2*width) & mask)
						d := int(packed >> uint(3*width) & mask)
						e := int(packed >> uint(4*width) & mask)
						g := int(packed >> uint(5*width) & mask)
						h := int(packed >> uint(6*width) & mask)
						j := int(packed >> uint(7*width) & mask)
						if max(a, b, c, d, e, g, h, j) >= alphaLen {
							return out, pos, false
						}
						dst8 := out[pos+char : pos+char+8]
						dst8[0], dst8[1], dst8[2], dst8[3] = base+byte(a), base+byte(b), base+byte(c), base+byte(d)
						dst8[4], dst8[5], dst8[6], dst8[7] = base+byte(e), base+byte(g), base+byte(h), base+byte(j)
						char += 8
						bit += 8 * width
					}
					if rem := length - char; rem > 0 && width == 5 && bit>>3+8 <= dataLen {
						packed := binary.LittleEndian.Uint64(data[bit>>3:]) >> uint(bit&7)
						codes := compactSpreadAlphabet5(packed)
						shift := uint((8 - rem) * 8)
						check := (codes << shift) >> shift
						if (check+uint64(128-alphaLen)*0x0101010101010101)&0x8080808080808080 != 0 {
							return out, pos, false
						}
						binary.LittleEndian.PutUint64(out[pos+char:], codes+uint64(base)*0x0101010101010101)
						char = length
					}
					for ; char < length; char++ {
						byteAt := bit >> 3
						var code uint64
						if byteAt+8 <= dataLen {
							code = (binary.LittleEndian.Uint64(data[byteAt:]) >> uint(bit&7)) & mask
						} else {
							code = compactReadBits(data, bit, width)
						}
						if int(code) >= alphaLen {
							return out, pos, false
						}
						out[pos+char] = base + byte(code)
						bit += width
					}
				} else {
					for char+8 <= length && bit>>3+8 <= dataLen {
						packed := binary.LittleEndian.Uint64(data[bit>>3:]) >> uint(bit&7)
						a := int(packed & mask)
						b := int(packed >> uint(width) & mask)
						c := int(packed >> uint(2*width) & mask)
						d := int(packed >> uint(3*width) & mask)
						e := int(packed >> uint(4*width) & mask)
						g := int(packed >> uint(5*width) & mask)
						h := int(packed >> uint(6*width) & mask)
						j := int(packed >> uint(7*width) & mask)
						if max(a, b, c, d, e, g, h, j) >= alphaLen {
							return out, pos, false
						}
						dst8 := out[pos+char : pos+char+8]
						dst8[0], dst8[1], dst8[2], dst8[3] = alpha[a], alpha[b], alpha[c], alpha[d]
						dst8[4], dst8[5], dst8[6], dst8[7] = alpha[e], alpha[g], alpha[h], alpha[j]
						char += 8
						bit += 8 * width
					}
					for ; char < length; char++ {
						byteAt := bit >> 3
						var code uint64
						if byteAt+8 <= dataLen {
							code = (binary.LittleEndian.Uint64(data[byteAt:]) >> uint(bit&7)) & mask
						} else {
							code = compactReadBits(data, bit, width)
						}
						if int(code) >= alphaLen {
							return out, pos, false
						}
						out[pos+char] = alpha[code]
						bit += width
					}
				}
				pos += length
			}
			st.bit = endBit
			st.next = ordinal + 1
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanExtCrossDelta:
			refHole := int(op.dFirst)
			isDate := op.pad&vccStreamFlagDate != 0
			excCount := int(op.dCount)
			bw := int(op.width)
			var val int64
			foundExc := false
			if excCount != 0 {
				if off, hit := scanBinarySearchExc16(op.suffix, vccCrossDeltaExcBytes, excCount, ordinal); hit {
					val = int64(binary.LittleEndian.Uint64(op.suffix[off+2:]))
					foundExc = true
				}
			}
			if !foundExc {
				var u uint64
				if bw != 0 {
					packed := op.prefix
					bitPos := ordinal * bw
					byteAt := bitPos >> 3
					if byteAt+8 <= len(packed) {
						u = (binary.LittleEndian.Uint64(packed[byteAt:]) >> uint(bitPos&7)) & op.mask
					} else {
						var ok bool
						u, ok = scanReadBitsAt(packed, bitPos, bw)
						if !ok {
							return out, pos, false
						}
					}
				}
				val = f.refInt[refHole] + op.base + int64(u)
			}
			if isDate {
				if val < 0 || val >= int64(dateLimit) {
					return out, pos, false
				}
				if hasDyn {
					if need := pos + len(op.static) + 12 + 32; need > len(out) {
						out = growScanFastOut(out, need)
					}
				}
				if len(op.static) != 0 {
					pos += scanCopyTiny(out[pos:], op.static)
				}
				writeCompactDate12Fast(out[pos:], int32(val))
				pos += 12
			} else {
				if hasDyn {
					if need := pos + len(op.static) + 21 + 32; need > len(out) {
						out = growScanFastOut(out, need)
					}
				}
				if len(op.static) != 0 {
					pos += scanCopyTiny(out[pos:], op.static)
				}
				pos += writeCanonicalIntFast(out[pos:], val)
			}
		case scanExtCrossFD:
			refHole := int(op.dFirst)
			refDictCount := int(op.mask)
			excCount := int(op.step)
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
				refID := int(f.refDict[refHole])
				if refID >= refDictCount {
					return out, pos, false
				}
				if mapWidth == 1 {
					bID = int(op.suffix[refID])
				} else {
					bID = int(binary.LittleEndian.Uint16(op.suffix[refID*2:]))
				}
			}
			if bID >= int(op.dCount) {
				return out, pos, false
			}
			if op.pad != 0 && !hasDyn {
				if op.pad == 1 {
					p := int(op.alphaBase) + bID*16
					el := int(f.skelBuf[p])
					*(*[16]byte)(out[pos:]) = *(*[16]byte)(f.skelBuf[p+1:])
					pos += el
					continue
				}
				if op.pad == 2 {
					p := int(op.alphaBase) + bID*32
					el := int(f.skelBuf[p])
					*(*[32]byte)(out[pos:]) = *(*[32]byte)(f.skelBuf[p+1:])
					pos += el
					continue
				}
				if op.pad == 3 {
					p := int(op.alphaBase) + bID*64
					el := int(f.skelBuf[p])
					*(*[64]byte)(out[pos:]) = *(*[64]byte)(f.skelBuf[p+1:])
					pos += el
					continue
				}
			}
			dStart := 0
			if bID != 0 {
				dStart = int(binary.LittleEndian.Uint16(op.alpha[(bID-1)*2:]))
			}
			dEnd := int(binary.LittleEndian.Uint16(op.alpha[bID*2:]))
			if dEnd < dStart || dEnd > len(op.prefix) {
				return out, pos, false
			}
			entryLen := dEnd - dStart
			if hasDyn {
				if need := pos + len(op.static) + entryLen + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			if entryLen != 0 {
				pos += scanCopyTiny(out[pos:], op.prefix[dStart:dEnd])
			}
		default:
			return out, pos, false
		}
	}
	tailStart := uint32(0)
	if holes != 0 {
		tailStart = meta.ends[holes-1]
	}
	tail := meta.static[tailStart:meta.ends[holes]]
	if hasDyn && pos+len(tail)+32 > len(out) {
		out = growScanFastOut(out, pos+len(tail)+32)
	}
	if len(tail) == 1 {
		out[pos] = tail[0]
		pos++
	} else if len(tail) != 0 {
		pos += scanCopyTiny(out[pos:], tail)
	}
	return out, pos, true
}
