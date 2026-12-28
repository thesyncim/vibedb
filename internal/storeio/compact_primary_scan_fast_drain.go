package storeio

import "encoding/binary"

// drainLeaf drains [startRow, limit) of a zero-overflow compact leaf. On
// fallback the first unhandled row is still pending. A callback error consumes
// its row, so a caller can resume at the returned position in either case.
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
		v.shapeCount > len(d.shapes) {
		return dst, startRow, false, nil
	}
	firstKey := d.keyBase + int64(startRow)*d.keyStep
	lastKey := d.keyBase + int64(limit-1)*d.keyStep
	keyCap := int64(100_000_000)
	if d.keyWidth == 9 {
		keyCap = 1_000_000_000
	}
	if firstKey < 0 || lastKey < 0 || firstKey >= keyCap || lastKey >= keyCap {
		return dst, startRow, false, nil
	}
	for s := range v.shapeCount {
		if d.shapeMaxRow[s] == 0 && f.extMask&(1<<uint(s)) == 0 {
			return dst, startRow, false, nil
		}
	}

	out, keyEnd := d.initDrainBuffer(dst, f.maxRowBytes)
	row := startRow
	handled := true
	var err error
	if f.canDrainShape10(v, d.keyWidth) {
		out, row, handled, err = f.drainShape10(d, v, out, keyEnd, row, limit, firstKey, fn)
	} else {
		if v.shapeCount == 1 && f.fixedMask&1 == 0 && f.extCompiledMask&1 != 0 && limit <= int(d.shapeRows[0]) {
			row, err = f.drainSingleCompiled(d, out, keyEnd, row, limit, firstKey, fn)
		}
		if err == nil && row < limit {
			out, row, handled, err = f.drainRows(d, v, out, keyEnd, row, limit, fn)
		}
	}
	if handled {
		d.keyState.value = d.keyBase + int64(row-1)*d.keyStep
	}
	d.keyState.next = row
	d.lastRow = row - 1
	return out, row, handled, err
}

// Only the digits change between callbacks. Reserve enough space for the
// compiled emitters' fixed 512-byte writes even for very short values.
func (d *CompactPrimaryScanDecoder) initDrainBuffer(dst []byte, maxRow int) ([]byte, int) {
	kp, ks := d.keyPrefix, d.keySuffix
	keyEnd := len(kp) + int(d.keyWidth) + len(ks)
	need := keyEnd + max(maxRow+128, 512)
	if cap(dst) < need {
		dst = make([]byte, need)
	}
	out := dst[:need]
	switch len(kp) {
	case 0:
	case 4:
		binary.LittleEndian.PutUint32(out, binary.LittleEndian.Uint32(kp))
	case 12:
		binary.LittleEndian.PutUint64(out, binary.LittleEndian.Uint64(kp))
		binary.LittleEndian.PutUint32(out[8:], binary.LittleEndian.Uint32(kp[8:]))
	default:
		scanCopyFast(out, kp)
	}
	if len(ks) != 0 {
		scanCopyFast(out[keyEnd-len(ks):], ks)
	}
	return out, keyEnd
}

// drainSingleCompiled uses the row rank as the stream ordinal until the
// plan's last safe word load. drainRows handles the packed stream tails.
func (f *CompactPrimaryScanFast) drainSingleCompiled(
	d *CompactPrimaryScanDecoder, out []byte, keyEnd, row, limit int, key int64,
	fn func(key, value []byte) error,
) (int, error) {
	plan := &f.extCompiled[0]
	limit = min(limit, int(plan.safeOrd))
	digits := out[len(d.keyPrefix):]
	width, step := d.keyWidth, d.keyStep
	for ; row < limit; row++ {
		if width == 8 {
			writeFixedUint8Fast(digits, uint32(key))
		} else {
			writeFixedUint9Fast(digits, uint32(key))
		}
		pos, ok := f.emitCompiledRowFast(out, keyEnd, plan, row, row, f.dictOL[:], d.fragments[:], f.skelBuf[:])
		if !ok {
			break
		}
		key += step
		if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos:pos]); err != nil {
			return row + 1, err
		}
	}
	return row, nil
}

func (f *CompactPrimaryScanFast) canDrainShape10(v *CompactPrimaryStripeView, width uint8) bool {
	if v.shapeCount <= 1 || v.shapeCount > 4 || v.shapeWidth != 2 || width != 8 || f.fixedMask != 0 {
		return false
	}
	for s := range v.shapeCount {
		id := f.extCompiled[s].fastID
		if f.extCompiledMask&(1<<uint(s)) == 0 || (id != 1 && id != 2) {
			return false
		}
	}
	return true
}

// initDrainOrdinals starts at the rank checkpoint and accounts for any
// rows already visited in this block before a partial drain.
func (v *CompactPrimaryStripeView) initDrainOrdinals(row int, next []int) bool {
	block := row / compactStreamRestart
	off := block * v.shapeCount * 2
	for s := range v.shapeCount {
		next[s] = int(binary.LittleEndian.Uint16(v.rankTable[off+s*2:]))
	}
	for at := block * compactStreamRestart; at < row; at++ {
		shape := v.rowShape(at)
		if shape < 0 || shape >= v.shapeCount {
			return false
		}
		next[shape]++
	}
	return true
}

// drainShape10 keeps two-bit shape codes and the four ordinal counters in
// the inner loop. Sequential keys usually need just the last two digits updated.
func (f *CompactPrimaryScanFast) drainShape10(
	d *CompactPrimaryScanDecoder, v *CompactPrimaryStripeView, out []byte,
	keyEnd, row, limit int, key int64, fn func(key, value []byte) error,
) ([]byte, int, bool, error) {
	var next, safe, rows [4]int
	count, codes := v.shapeCount, v.shapeCodes
	for s := range count {
		safe[s] = int(f.extCompiled[s].safeOrd)
		rows[s] = int(d.shapeRows[s])
	}
	prefix, step := len(d.keyPrefix), d.keyStep
	dateLimit := int32(compactDaysBeforeYear(10_000))
	// The first row and each carry rewrite the whole key. Between them
	// only the last pair of digits changes.
	pair := 100
	pairDst := out[prefix+6 : prefix+8]
	keySlice, valSlice := out[:keyEnd:keyEnd], out[keyEnd:]
	for row < limit {
		if !v.initDrainOrdinals(row, next[:]) {
			return out, row, false, nil
		}
		end := min((row/compactStreamRestart+1)*compactStreamRestart, limit)
		// If even a block containing only one shape cannot exhaust
		// its safe ordinals, all four packed codes can use word loads.
		batch := step == 1
		for shape := range count {
			if safe[shape]-next[shape] < end-row {
				batch = false
				break
			}
		}
		for row < end {
			if batch && row&3 == 0 && row+4 <= end && pair <= 96 {
				valBuf := (*[512]byte)(valSlice)
				sc := codes[row>>2]
				s0, s1 := int(sc&3), int(sc>>2&3)
				s2, s3 := int(sc>>4&3), int(sc>>6)
				if s0 < count && s1 < count && s2 < count && s3 < count {
					o0 := next[s0]
					next[s0]++
					o1 := next[s1]
					next[s1]++
					o2 := next[s2]
					next[s2]++
					o3 := next[s3]
					next[s3]++
					// Row 0
					binary.LittleEndian.PutUint16(pairDst, canonicalDecimalPairU16[pair])
					pair++
					p0 := &f.extCompiled[s0]
					var n0 int
					var ok0 bool
					if p0.fastID == 1 {
						n0, ok0 = emitCompiledShape10F32Buf(valBuf, p0, row, o0, &f.skelBuf, &f.bitsBuf)
					} else {
						n0, ok0 = emitCompiledShape10F64Buf(valBuf, p0, row, o0, &f.skelBuf, &f.bitsBuf)
					}
					if !ok0 {
						return out, row, false, nil
					}
					key++
					if err := fn(keySlice, valSlice[:n0:n0]); err != nil {
						return out, row + 1, true, err
					}
					row++

					// Row 1
					binary.LittleEndian.PutUint16(pairDst, canonicalDecimalPairU16[pair])
					pair++
					p1 := &f.extCompiled[s1]
					var n1 int
					var ok1 bool
					if p1.fastID == 1 {
						n1, ok1 = emitCompiledShape10F32Buf(valBuf, p1, row, o1, &f.skelBuf, &f.bitsBuf)
					} else {
						n1, ok1 = emitCompiledShape10F64Buf(valBuf, p1, row, o1, &f.skelBuf, &f.bitsBuf)
					}
					if !ok1 {
						return out, row, false, nil
					}
					key++
					if err := fn(keySlice, valSlice[:n1:n1]); err != nil {
						return out, row + 1, true, err
					}
					row++

					// Row 2
					binary.LittleEndian.PutUint16(pairDst, canonicalDecimalPairU16[pair])
					pair++
					p2 := &f.extCompiled[s2]
					var n2 int
					var ok2 bool
					if p2.fastID == 1 {
						n2, ok2 = emitCompiledShape10F32Buf(valBuf, p2, row, o2, &f.skelBuf, &f.bitsBuf)
					} else {
						n2, ok2 = emitCompiledShape10F64Buf(valBuf, p2, row, o2, &f.skelBuf, &f.bitsBuf)
					}
					if !ok2 {
						return out, row, false, nil
					}
					key++
					if err := fn(keySlice, valSlice[:n2:n2]); err != nil {
						return out, row + 1, true, err
					}
					row++

					// Row 3
					binary.LittleEndian.PutUint16(pairDst, canonicalDecimalPairU16[pair])
					pair++
					p3 := &f.extCompiled[s3]
					var n3 int
					var ok3 bool
					if p3.fastID == 1 {
						n3, ok3 = emitCompiledShape10F32Buf(valBuf, p3, row, o3, &f.skelBuf, &f.bitsBuf)
					} else {
						n3, ok3 = emitCompiledShape10F64Buf(valBuf, p3, row, o3, &f.skelBuf, &f.bitsBuf)
					}
					if !ok3 {
						return out, row, false, nil
					}
					key++
					if err := fn(keySlice, valSlice[:n3:n3]); err != nil {
						return out, row + 1, true, err
					}
					row++
					continue
				}
			}
			shape := int(codes[row>>2] >> uint((row&3)*2) & 3)
			ordinal := next[shape]
			if shape >= count || ordinal >= rows[shape] {
				return out, row, false, nil
			}
			next[shape]++
			if step == 1 && pair < 100 {
				binary.LittleEndian.PutUint16(pairDst, canonicalDecimalPairU16[pair])
				pair++
			} else {
				writeFixedUint8Fast(out[prefix:], uint32(key))
				pair = int(uint32(key)%100) + 1
			}
			var pos int
			var ok bool
			if ordinal >= safe[shape] {
				out, pos, ok = f.appendExtRow(d, out, keyEnd, shape, row, ordinal, f.dictOL[:], d.fragments[:], dateLimit)
				keySlice, valSlice = out[:keyEnd:keyEnd], out[keyEnd:]
				pairDst = out[prefix+6 : prefix+8]
			} else {
				plan := &f.extCompiled[shape]
				buf := (*[512]byte)(valSlice)
				var n int
				if plan.fastID == 1 {
					n, ok = emitCompiledShape10F32Buf(buf, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
				} else {
					n, ok = emitCompiledShape10F64Buf(buf, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
				}
				pos = keyEnd + n
			}
			if !ok {
				return out, row, false, nil
			}
			key += step
			if err := fn(keySlice, out[keyEnd:pos:pos]); err != nil {
				return out, row + 1, true, err
			}
			row++
		}
	}
	return out, row, true, nil
}

func (f *CompactPrimaryScanFast) drainRows(
	d *CompactPrimaryScanDecoder, v *CompactPrimaryStripeView, out []byte,
	keyEnd, row, limit int, fn func(key, value []byte) error,
) ([]byte, int, bool, error) {
	key, step := d.keyBase+int64(row)*d.keyStep, d.keyStep
	prefix, width := len(d.keyPrefix), d.keyWidth
	count, codes, bits := v.shapeCount, v.shapeCodes, v.shapeWidth
	dateLimit := int32(compactDaysBeforeYear(10_000))
	var next [compactPrimaryScanShapes]int
	for row < limit {
		end := min((row/compactStreamRestart+1)*compactStreamRestart, limit)
		if count != 1 && !v.initDrainOrdinals(row, next[:]) {
			return out, row, false, nil
		}
		for ; row < end; row++ {
			shape, ordinal := 0, row
			if count != 1 {
				if bits == 2 {
					shape = int(codes[row>>2] >> uint((row&3)*2) & 3)
				} else {
					shape = int(compactReadBits(codes, row*bits, bits))
				}
				if shape >= count {
					return out, row, false, nil
				}
				ordinal = next[shape]
				next[shape]++
			}
			if ordinal >= int(d.shapeRows[shape]) {
				return out, row, false, nil
			}
			if width == 8 {
				writeFixedUint8Fast(out[prefix:], uint32(key))
			} else {
				writeFixedUint9Fast(out[prefix:], uint32(key))
			}

			var pos int
			var ok bool
			switch {
			case f.fixedMask&(1<<uint(shape)) != 0:
				pos, ok = f.emitFixedRow(d, out, keyEnd, shape, row, ordinal, dateLimit)
			case f.extCompiledMask&(1<<uint(shape)) != 0 && ordinal < int(f.extCompiled[shape].safeOrd):
				plan := &f.extCompiled[shape]
				switch plan.fastID {
				case 1:
					pos, ok = emitCompiledShape10F32(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
				case 2:
					pos, ok = emitCompiledShape10F64(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
				default:
					pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, ordinal, f.dictOL[:], d.fragments[:], f.skelBuf[:])
				}
			case f.extMask&(1<<uint(shape)) != 0:
				out, pos, ok = f.appendExtRow(d, out, keyEnd, shape, row, ordinal, f.dictOL[:], d.fragments[:], dateLimit)
			default:
				out, pos, ok = f.emitFragmentRow(d, out, keyEnd, shape, row, ordinal, dateLimit)
			}
			if !ok {
				return out, row, false, nil
			}
			key += step
			if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos:pos]); err != nil {
				return out, row + 1, true, err
			}
		}
	}
	return out, row, true, nil
}

// emitFixedRow copies the shape once, then fills its fixed-width holes.
func (f *CompactPrimaryScanFast) emitFixedRow(
	d *CompactPrimaryScanDecoder, out []byte, keyEnd, shape, row, ordinal int, dateLimit int32,
) (int, bool) {
	off, n := int(f.skelOff[shape]), int(f.skelLen[shape])
	value := out[keyEnd : keyEnd+n]
	scanCopyFast(value, f.skelBuf[off:off+n])
	meta := &d.shapes[shape]
	ops := f.fixedOps[meta.first : meta.first+meta.holes]
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case scanHoleDictFrag16, scanHoleDictFrag32, scanHoleDictFrag:
			id, ok := scanReadBitsWord(op.data, ordinal, int(op.width), op.mask)
			if !ok || id >= uint64(op.dCount) {
				return 0, false
			}
			ol := f.dictOL[int(op.dFirst)+int(id)]
			start, size := int(ol&0xffff), int(ol>>16)
			scanCopyFast(value[op.off:int(op.off)+size], d.fragments[start:start+size])
		case scanHoleDate:
			offset, ok := scanReadBitsWord(op.data, ordinal, int(op.width), op.mask)
			day := int32(op.base) + int32(offset)
			if !ok || day < 0 || day >= dateLimit {
				return 0, false
			}
			writeCompactDate12Fast(value[op.off:], day)
		case scanHoleRankAffine, scanExtPrefixIntLinear:
			index := row
			if op.kind == scanExtPrefixIntLinear {
				index = ordinal
			}
			v := op.base + op.step*int64(index)
			if v < 0 || v >= 100_000_000 {
				return 0, false
			}
			writeFixedUint8Fast(value[op.off:], uint32(v))
		default:
			return 0, false
		}
	}
	return keyEnd + n, true
}

// emitFragmentRow renders variable-width holes. The output buffer includes
// room for the wide fragment copies beyond the end of the current value.
func (f *CompactPrimaryScanFast) emitFragmentRow(
	d *CompactPrimaryScanDecoder, out []byte, pos, shape, row, ordinal int, dateLimit int32,
) ([]byte, int, bool) {
	meta := &d.shapes[shape]
	holes := int(meta.holes)
	ops := d.holeOps[meta.first : int(meta.first)+holes]
	frags := d.fragments[:]
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case scanHoleDictFrag16, scanHoleDictFrag32, scanHoleDictFrag:
			id, ok := scanReadBitsWord(op.data, ordinal, int(op.width), op.mask)
			if !ok || id >= uint64(op.dCount) {
				return out, pos, false
			}
			ol := f.dictOL[int(op.dFirst)+int(id)]
			start, size := int(ol&0xffff), int(ol>>16)
			switch {
			case op.kind == scanHoleDictFrag16 && start+16 <= len(frags):
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[start:])
			case op.kind == scanHoleDictFrag32 && start+32 <= len(frags):
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[start:])
			default:
				scanCopyFast(out[pos:], frags[start:start+size])
			}
			pos += size
		case scanHoleRankAffine:
			value := op.base + op.step*int64(row)
			if value < 0 {
				return out, pos, false
			}
			if len(op.data) != 0 {
				pos += scanCopyFast(out[pos:], op.data)
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			var ok bool
			pos, ok = scanAppendPaddedUint(out, pos, value, op.pad, op.width)
			if !ok {
				return out, pos, false
			}
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanHoleFOR, scanHoleDate:
			offset, ok := scanReadBitsWord(op.data, ordinal, int(op.width), op.mask)
			if !ok {
				return out, pos, false
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			if op.kind == scanHoleFOR {
				pos += writeCanonicalIntFast(out[pos:], op.base+int64(offset))
				continue
			}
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
			return out, pos, false
		}
	}
	tailStart := uint32(0)
	if holes != 0 {
		tailStart = meta.ends[holes-1]
	}
	pos += scanCopyFast(out[pos:], meta.static[tailStart:meta.ends[holes]])
	return out, pos, true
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
