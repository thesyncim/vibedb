package storeio

import "encoding/binary"

// packedDeltaOffset is where the block offsets of a stream of packed deltas
// start in its data, or -1 for other streams.
func (v *compactStreamView) packedDeltaOffset() int {
	if v.kind == compactStreamDeltaPack {
		return 0
	}
	if v.kind == compactStreamPrefixInt && len(v.data) >= 2 && v.data[0]&6 == 4 {
		return 2
	}
	return -1
}

// uvarintDeltaOffset is where the block offsets of a stream of uvarint deltas
// start in its data, or -1 for other streams.
func (v *compactStreamView) uvarintDeltaOffset() int {
	if v.kind == compactStreamDelta {
		return 0
	}
	if v.kind == compactStreamPrefixInt && len(v.data) >= 2 && v.data[0]&6 == 0 {
		return 2
	}
	return -1
}

func uvarintDeltaIntegerSeq(
	v *compactStreamView,
	prefix int,
	row int,
	primed bool,
	prevBlock, prevSteps int,
	prevVal int64,
	prevCursor int,
) (int64, int, int, int64, int, bool) {
	if row < 0 || row >= v.count {
		return 0, 0, 0, 0, 0, false
	}
	block := row / compactStreamRestart
	off := prefix + block*4
	if off+4 > len(v.data) {
		return 0, 0, 0, 0, 0, false
	}
	steps := row - block*compactStreamRestart
	var value int64
	var startStep, cursor int
	if primed && block == prevBlock && steps >= prevSteps {
		value = prevVal
		startStep = prevSteps
		cursor = prevCursor
	} else {
		cursor = int(binary.LittleEndian.Uint32(v.data[off:]))
		if cursor < 0 || len(v.data)-cursor < 8 {
			return 0, 0, 0, 0, 0, false
		}
		value = int64(binary.LittleEndian.Uint64(v.data[cursor:]))
		cursor += 8
		startStep = 0
	}
	for i := startStep; i < steps; i++ {
		u, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok {
			return 0, 0, 0, 0, 0, false
		}
		cursor += n
		value += int64(u>>1) ^ -int64(u&1)
	}
	return value, block, steps, value, cursor, true
}

func (sc *MaskProjectScratch) decodeDictCached(st *compactStreamView, id int, seen *uint64) (CompactPointValue, bool) {
	if id >= 0 && id < 64 && *seen&(uint64(1)<<uint(id)) != 0 {
		return sc.dictVals[id], true
	}
	raw, ok := st.dictionaryEntry(id)
	if !ok {
		return CompactPointValue{}, false
	}
	val, ok := parseCompactPointScalar(raw, sc.KeepRaw)
	if !ok {
		return CompactPointValue{}, false
	}
	if val.Kind == CompactPointString || val.Kind == CompactPointRaw {
		start := len(sc.valueBuf)
		sc.valueBuf = append(sc.valueBuf, raw...)
		copied := sc.valueBuf[start:]
		val.Raw = copied
		if val.Kind == CompactPointString {
			val.Text = copied[1 : len(copied)-1]
		}
	} else {
		val.Raw = nil
	}
	if id >= 0 && id < 64 {
		sc.dictVals[id] = val
		*seen |= uint64(1) << uint(id)
	}
	return val, true
}

func isPlainJSONStreamParts(st *compactStreamView) bool {
	if st.kind == compactStreamPrefixInt && st.dictCount == 2 {
		p, pOK := st.dictionaryEntry(0)
		sf, sOK := st.dictionaryEntry(1)
		return pOK && sOK && isPlainJSONStringParts(p, nil, sf)
	}
	if st.kind == compactStreamAlphabet && st.dictCount == 3 && len(st.dictDir) >= 4 {
		alphaEnd := int(binary.LittleEndian.Uint16(st.dictDir))
		prefEnd := int(binary.LittleEndian.Uint16(st.dictDir[2:]))
		if alphaEnd > 0 && prefEnd >= alphaEnd && prefEnd <= len(st.dictData) {
			return isPlainJSONStringParts(st.dictData[alphaEnd:prefEnd], st.dictData[:alphaEnd], st.dictData[prefEnd:])
		}
	}
	return false
}

func isPlainJSONStringParts(prefix, alphabet, suffix []byte) bool {
	if len(prefix) == 0 || prefix[0] != '"' || len(suffix) == 0 || suffix[len(suffix)-1] != '"' {
		return false
	}
	for _, b := range prefix[1:] {
		if b == '\\' || b < 0x20 || b == '"' {
			return false
		}
	}
	for _, b := range alphabet {
		if b == '\\' || b < 0x20 || b == '"' {
			return false
		}
	}
	for _, b := range suffix[:len(suffix)-1] {
		if b == '\\' || b < 0x20 || b == '"' {
			return false
		}
	}
	return true
}

func (sc *MaskProjectScratch) decodeSingleShapeDirectColumn(
	shape int, st *compactStreamView, hole int, hasVCC1 bool, colBase, nRows int,
) bool {
	cols := sc.cols[colBase : colBase+nRows]
	ranks := sc.ranks[:nRows]
	ords := sc.ordinals[:nRows]
	if hasVCC1 && (st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD) {
		refs := &sc.shapeVCCRefs[shape]
		for ri, rank := range ranks {
			val, ok := decodeMaskDirectHoleVCC1(*st, hole, rank, ords[ri], refs, &sc.valueBuf, sc.KeepRaw)
			if !ok {
				return false
			}
			cols[ri] = val
		}
		return true
	}
	switch st.kind {
	case compactStreamDeltaPack:
		primed := false
		var dpBlock, dpSteps, dpBitPos int
		var dpVal int64
		for ri, rank := range ranks {
			coord := st.shapeCoordinate(rank, ords[ri])
			var iv int64
			var ok bool
			iv, dpBlock, dpSteps, dpVal, dpBitPos, ok = packedDeltaIntegerSeq(
				st, 0, coord, primed, dpBlock, dpSteps, dpVal, dpBitPos,
			)
			if !ok {
				return false
			}
			primed = true
			cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
		}
		return true
	case compactStreamDelta:
		primed := false
		var uvBlock, uvSteps, uvCursor int
		var uvVal int64
		for ri, rank := range ranks {
			coord := st.shapeCoordinate(rank, ords[ri])
			var iv int64
			var ok bool
			iv, uvBlock, uvSteps, uvVal, uvCursor, ok = uvarintDeltaIntegerSeq(
				st, 0, coord, primed, uvBlock, uvSteps, uvVal, uvCursor,
			)
			if !ok {
				return false
			}
			primed = true
			cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
		}
		return true
	case compactStreamFOR:
		if len(st.data) < 8 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(st.data))
		width := int(st.width)
		bitsData := st.data[8:]
		if width == 0 {
			for ri := range ranks {
				cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: base}
			}
			return true
		}
		if width <= 56 {
			mask := (uint64(1) << uint(width)) - 1
			for ri, rank := range ranks {
				coord := st.shapeCoordinate(rank, ords[ri])
				bitPos := coord * width
				byteAt := bitPos >> 3
				var off uint64
				if byteAt+8 <= len(bitsData) {
					off = (binary.LittleEndian.Uint64(bitsData[byteAt:]) >> uint(bitPos&7)) & mask
				} else {
					off = compactReadBits(bitsData, bitPos, width)
				}
				cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: base + int64(off)}
			}
			return true
		}
		for ri, rank := range ranks {
			coord := st.shapeCoordinate(rank, ords[ri])
			iv := base + int64(compactReadBits(bitsData, coord*width, width))
			cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
		}
		return true
	case compactStreamDictionary:
		width := int(st.width)
		mask := uint64(0)
		if width > 0 {
			mask = (uint64(1) << uint(width)) - 1
		}
		dictData := st.data
		var seen uint64
		for ri, rank := range ranks {
			coord := st.shapeCoordinate(rank, ords[ri])
			var id int
			if width != 0 {
				bitPos := coord * width
				byteAt := bitPos >> 3
				if width <= 16 && byteAt+8 <= len(dictData) {
					id = int((binary.LittleEndian.Uint64(dictData[byteAt:]) >> uint(bitPos&7)) & mask)
				} else {
					id = int(compactReadBits(dictData, bitPos, width))
				}
			}
			val, ok := sc.decodeDictCached(st, id, &seen)
			if !ok {
				return false
			}
			cols[ri] = val
		}
		return true
	case compactStreamPrefixInt:
		if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
			for ri, rank := range ranks {
				coord := st.shapeCoordinate(rank, ords[ri])
				cols[ri] = CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(coord)*step}
			}
			return true
		}
		if len(st.data) >= 2 && st.dictCount == 2 {
			prefix, pOK := st.dictionaryEntry(0)
			suffix, sOK := st.dictionaryEntry(1)
			plainStr := pOK && sOK && isPlainJSONStringParts(prefix, nil, suffix)
			mode := st.data[0] & 6
			if mode == 4 || mode == 0 {
				primed := false
				var blk, stp, pos int
				var iv, prevVal int64
				for ri, rank := range ranks {
					coord := st.shapeCoordinate(rank, ords[ri])
					var ok bool
					if mode == 4 {
						iv, blk, stp, prevVal, pos, ok = packedDeltaIntegerSeq(st, 2, coord, primed, blk, stp, prevVal, pos)
					} else {
						iv, blk, stp, prevVal, pos, ok = uvarintDeltaIntegerSeq(st, 2, coord, primed, blk, stp, prevVal, pos)
					}
					if !ok {
						return false
					}
					primed = true
					start := len(sc.valueBuf)
					sc.valueBuf, ok = st.appendPrefixInteger(sc.valueBuf, iv)
					if !ok {
						return false
					}
					if plainStr {
						raw := sc.valueBuf[start:]
						cols[ri] = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
					} else {
						val, vok := parseCompactPointScalar(sc.valueBuf[start:], sc.KeepRaw)
						if !vok {
							return false
						}
						cols[ri] = val
					}
				}
				return true
			}
		}
	case compactStreamAlphabet:
		ti := sc.shapeTplIdx[shape]
		if ti < maxMaskCachedShapes {
			plainStr := isPlainJSONStreamParts(st)
			seq := &sc.seqState[ti]
			primed := false
			for ri, rank := range ranks {
				coord := st.shapeCoordinate(rank, ords[ri])
				if !primed || !seq.skipAlphabet(st, coord) {
					seq.seek(st, coord)
					primed = true
				}
				start := len(sc.valueBuf)
				out, ok := seq.appendValue(sc.valueBuf, st, coord)
				if !ok {
					return false
				}
				sc.valueBuf = out
				if plainStr {
					raw := out[start:]
					cols[ri] = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
				} else {
					val, vok := parseCompactPointScalar(out[start:], sc.KeepRaw)
					if !vok {
						return false
					}
					cols[ri] = val
				}
			}
			return true
		}
	}
	for ri, rank := range ranks {
		coord := st.shapeCoordinate(rank, ords[ri])
		val, ok := decodeMaskDirectHole(*st, coord, &sc.valueBuf, sc.KeepRaw)
		if !ok {
			return false
		}
		cols[ri] = val
	}
	return true
}

func packedDeltaIntegerSeq(
	v *compactStreamView,
	prefix int, // where the block offsets start in v.data
	row int,
	primed bool,
	prevBlock, prevSteps int,
	prevVal int64,
	prevBitPos int,
) (int64, int, int, int64, int, bool) {
	if row < 0 || row >= v.count {
		return 0, 0, 0, 0, 0, false
	}
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[prefix+block*4:]))
	steps := row - block*compactStreamRestart
	var value int64
	var startStep, bitPos int
	if primed && block == prevBlock && steps >= prevSteps {
		value = prevVal
		startStep = prevSteps
		bitPos = prevBitPos
	} else {
		value = int64(binary.LittleEndian.Uint64(v.data[cursor:]))
		startStep = 0
		bitPos = 0
	}
	if startStep == steps {
		return value, block, steps, value, bitPos, true
	}
	width := int(v.data[cursor+8])
	if width == 0 {
		return value, block, steps, value, bitPos, true
	}
	if width > 32 {
		val, ok := v.packedDeltaIntegerAt(row, prefix)
		return val, -1, 0, 0, 0, ok
	}
	packed := v.data[cursor+9:]
	mask := (uint64(1) << uint(width)) - 1
	uWidth := uint(width)
	var word uint64
	bitsLeft := 0
	for i := startStep; i < steps; i++ {
		if bitsLeft < width {
			byteOff := bitPos >> 3
			if byteOff+8 <= len(packed) {
				word = binary.LittleEndian.Uint64(packed[byteOff:]) >> uint(bitPos&7)
				bitsLeft = 64 - (bitPos & 7)
			} else {
				u := compactReadBits(packed, bitPos, width)
				value += int64(u>>1) ^ -int64(u&1)
				bitPos += width
				bitsLeft = 0
				continue
			}
		}
		u := word & mask
		value += int64(u>>1) ^ -int64(u&1)
		word >>= uWidth
		bitsLeft -= width
		bitPos += width
	}
	return value, block, steps, value, bitPos, true
}

func decodeMaskDirectHole(stream compactStreamView, coord int, valueBuf *[]byte, keepRaw bool) (CompactPointValue, bool) {
	switch stream.kind {
	case compactStreamFOR:
		if len(stream.data) < 8 {
			return CompactPointValue{}, false
		}
		base := int64(binary.LittleEndian.Uint64(stream.data))
		iv := base + int64(compactReadBits(stream.data[8:], coord*int(stream.width), int(stream.width)))
		return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
	case compactStreamDelta:
		if iv, ok := stream.restartInteger(coord, 0); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
		}
		return CompactPointValue{}, false
	case compactStreamDeltaPack:
		if iv, ok := packedDeltaIntegerFast(stream, coord); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
		}
		return CompactPointValue{}, false
	case compactStreamRankAffine:
		if stream.rankAffineIsNumber() {
			if iv, ok := stream.rankAffineInteger(coord); ok {
				return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
			}
			return CompactPointValue{}, false
		}
	case compactStreamPrefixInt:
		if first, step, ok := stream.barePrefixIntegerArithmetic(); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(coord)*step}, true
		}
	}
	start := len(*valueBuf)
	out, ok := stream.appendValue(*valueBuf, coord)
	if !ok {
		return CompactPointValue{}, false
	}
	*valueBuf = out
	return parseCompactPointScalar(out[start:], keepRaw)
}

func decodeMaskDirectHoleVCC1(
	stream compactStreamView,
	hole, rank, ord int,
	vccRefs *[vccMaxRefHoles]compactStreamView,
	valueBuf *[]byte,
	keepRaw bool,
) (CompactPointValue, bool) {
	coord := stream.shapeCoordinate(rank, ord)
	if stream.kind == compactStreamCrossDelta && len(stream.data) >= vccCrossDeltaHdrBytes && stream.data[3]&vccStreamFlagDate == 0 {
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole < hole && refHole < vccMaxRefHoles {
			refCoord := vccRefs[refHole].shapeCoordinate(rank, ord)
			if refVal, ok := vccRefs[refHole].vccIntAt(refCoord); ok {
				if iv, _, ok := stream.decodeCrossDeltaAt(coord, refVal); ok {
					return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
				}
			}
		}
		return CompactPointValue{}, false
	}
	start := len(*valueBuf)
	out, ok := appendMaskHoleVCC1(*valueBuf, stream, hole, rank, ord, vccRefs)
	if !ok {
		return CompactPointValue{}, false
	}
	*valueBuf = out
	return parseCompactPointScalar(out[start:], keepRaw)
}

func appendMaskHoleVCC1(
	dst []byte,
	stream compactStreamView,
	hole, rank, ord int,
	vccRefs *[vccMaxRefHoles]compactStreamView,
) ([]byte, bool) {
	coord := stream.shapeCoordinate(rank, ord)
	switch stream.kind {
	case compactStreamCrossDelta:
		if len(stream.data) < vccCrossDeltaHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles {
			return dst, false
		}
		refCoord := vccRefs[refHole].shapeCoordinate(rank, ord)
		refVal, ok := vccRefs[refHole].vccIntAt(refCoord)
		if !ok {
			return dst, false
		}
		return stream.appendCrossDeltaAt(dst, coord, refVal)
	case compactStreamCrossFD:
		if len(stream.data) < vccCrossFDHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles {
			return dst, false
		}
		refCoord := vccRefs[refHole].shapeCoordinate(rank, ord)
		refID, ok := vccRefs[refHole].vccDictIDAt(refCoord)
		if !ok {
			return dst, false
		}
		return stream.appendCrossFDAt(dst, coord, refID)
	default:
		return stream.appendValue(dst, coord)
	}
}
