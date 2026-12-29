package storeio

import "encoding/binary"

// appendValueOrdinalVCC1 renders a shape containing compactStreamCrossDelta or
// compactStreamCrossFD streams using O(1) stack-cached reference values/IDs.
func (v *CompactPrimaryStripeView) appendValueOrdinalVCC1(
	dst []byte,
	entry compactPrimaryShapeView,
	row, ordinal int,
) ([]byte, bool) {
	holes := entry.template.holes
	if len(entry.template.ends) < (holes+1)*4 {
		return dst, false
	}
	start := len(dst)
	var refInt [vccMaxRefHoles]int64
	var refDict [vccMaxRefHoles]uint32
	var refIntMask uint16
	var refDictMask uint16

	static := entry.template.static
	ends := entry.template.ends
	streamRaw := entry.streamRaw
	previous := uint32(0)
	for hole := range holes {
		end := binary.LittleEndian.Uint32(ends[hole*4:])
		dst = append(dst, static[previous:end]...)
		previous = end
		dictCount, dirEnd, dataOff, total := compactStreamBounds(streamRaw)
		if total == 0 {
			return dst[:start], false
		}
		kind := streamRaw[0]
		width := streamRaw[1]
		count := int(binary.LittleEndian.Uint32(streamRaw[4:]))
		data := streamRaw[dataOff:total]
		switch kind {
		case compactStreamDictionary:
			if ordinal < 0 || ordinal >= count {
				return dst[:start], false
			}
			var id uint32
			if width == 0 {
				id = 0
			} else {
				bit := ordinal * int(width)
				byteIdx := bit >> 3
				shift := bit & 7
				if width <= 8 && byteIdx < len(data) && shift+int(width) <= 8 {
					id = uint32((data[byteIdx] >> shift) & ((1 << width) - 1))
				} else {
					id = uint32(compactReadBits(data, bit, int(width)))
				}
			}
			if hole < vccMaxRefHoles {
				refDict[hole] = id
				refDictMask |= 1 << uint(hole)
			}
			if dictCount == 1 && width == 0 {
				dst = append(dst, streamRaw[dirEnd:dataOff]...)
			} else {
				dictDir := streamRaw[compactStreamHeader:dirEnd]
				dictData := streamRaw[dirEnd:dataOff]
				if int(id) >= dictCount {
					return dst[:start], false
				}
				es := uint32(0)
				if id != 0 {
					es = uint32(binary.LittleEndian.Uint16(dictDir[(id-1)*2:]))
				}
				ee := uint32(binary.LittleEndian.Uint16(dictDir[id*2:]))
				if ee < es || uint64(ee) > uint64(len(dictData)) {
					return dst[:start], false
				}
				dst = append(dst, dictData[es:ee]...)
			}
		case compactStreamCrossFD:
			if len(data) < vccCrossFDHdrBytes || ordinal < 0 || ordinal >= count {
				return dst[:start], false
			}
			refHole := int(binary.LittleEndian.Uint16(data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refDictMask&(1<<uint(refHole)) == 0 {
				return dst[:start], false
			}
			stream := compactStreamView{
				kind: kind, width: width, count: count, dictCount: dictCount,
				dictDir:  streamRaw[compactStreamHeader:dirEnd],
				dictData: streamRaw[dirEnd:dataOff],
				data:     data, encoded: total, dict: v.dict,
			}
			var ok bool
			dst, ok = stream.appendCrossFDAt(dst, ordinal, refDict[refHole])
			if !ok {
				return dst[:start], false
			}
		case compactStreamCrossDelta:
			if len(data) < vccCrossDeltaHdrBytes || ordinal < 0 || ordinal >= count {
				return dst[:start], false
			}
			refHole := int(binary.LittleEndian.Uint16(data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refIntMask&(1<<uint(refHole)) == 0 {
				return dst[:start], false
			}
			stream := compactStreamView{
				kind: kind, width: width, count: count, dictCount: dictCount,
				data: data, encoded: total, dict: v.dict,
			}
			var ok bool
			dst, ok = stream.appendCrossDeltaAt(dst, ordinal, refInt[refHole])
			if !ok {
				return dst[:start], false
			}
		case compactStreamFOR:
			if ordinal < 0 || ordinal >= count || len(data) < 8 {
				return dst[:start], false
			}
			base := int64(binary.LittleEndian.Uint64(data))
			var off uint64
			if width != 0 {
				bit := ordinal * int(width)
				byteIdx := bit >> 3
				shift := bit & 7
				if width <= 8 && 8+byteIdx < len(data) && shift+int(width) <= 8 {
					off = uint64((data[8+byteIdx] >> uint(shift)) & ((1 << width) - 1))
				} else {
					off = compactReadBits(data[8:], bit, int(width))
				}
			}
			val := base + int64(off)
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			dst = vccAppendCanonicalInt(dst, val)
		case compactStreamDate:
			if ordinal < 0 || ordinal >= count || len(data) < 4 {
				return dst[:start], false
			}
			base := int32(binary.LittleEndian.Uint32(data))
			val := int64(base + int32(compactReadBits(data[4:], ordinal*int(width), int(width))))
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			dst = appendCompactDate(dst, int32(val))
		case compactStreamDeltaPack:
			if ordinal < 0 || ordinal >= count {
				return dst[:start], false
			}
			block := ordinal / compactStreamRestart
			if block*4+4 > len(data) {
				return dst[:start], false
			}
			cursor := int(binary.LittleEndian.Uint32(data[block*4:]))
			if len(data)-cursor < 9 {
				return dst[:start], false
			}
			val := int64(binary.LittleEndian.Uint64(data[cursor:]))
			bw := int(data[cursor+8])
			if steps := ordinal - block*compactStreamRestart; steps > 0 && bw > 0 {
				val = decodePackedDeltaSteps(val, data[cursor+9:], bw, steps)
			}
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			dst = vccAppendCanonicalInt(dst, val)
		case compactStreamDelta:
			stream := compactStreamView{
				kind: kind, width: width, count: count, dictCount: dictCount,
				data: data, encoded: total, dict: v.dict,
			}
			val, decOK := stream.restartInteger(ordinal, 0)
			if !decOK {
				return dst[:start], false
			}
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			dst = vccAppendCanonicalInt(dst, val)
		default:
			stream := compactStreamView{
				kind: kind, width: width, count: count, dictCount: dictCount,
				dictDir:  streamRaw[compactStreamHeader:dirEnd],
				dictData: streamRaw[dirEnd:dataOff],
				data:     data, encoded: total, dict: v.dict,
			}
			var ok bool
			dst, ok = stream.appendValue(dst, stream.shapeCoordinate(row, ordinal))
			if !ok {
				return dst[:start], false
			}
		}
		streamRaw = streamRaw[total:]
	}
	return append(dst, static[previous:]...), true
}

func (v *CompactPrimaryStripeView) valueLengthVCC1(
	entry compactPrimaryShapeView,
	row, ordinal int,
) (int, bool) {
	holes := entry.template.holes
	ends := entry.template.ends
	static := entry.template.static
	if len(ends) < (holes+1)*4 {
		return 0, false
	}
	var refInt [vccMaxRefHoles]int64
	var refDict [vccMaxRefHoles]uint32
	var refIntMask uint16
	var refDictMask uint16

	length := 0
	previous := uint32(0)
	streamRaw := entry.streamRaw
	for hole := range holes {
		end := binary.LittleEndian.Uint32(ends[hole*4:])
		if end < previous || uint64(end) > uint64(len(static)) {
			return 0, false
		}
		part := int(end - previous)
		if length > int(^uint(0)>>1)-part {
			return 0, false
		}
		length += part
		previous = end

		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return 0, false
		}
		switch stream.kind {
		case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamDate:
			val, decOK := stream.vccIntAt(ordinal)
			if !decOK {
				return 0, false
			}
			if hole < vccMaxRefHoles {
				refInt[hole] = val
				refIntMask |= 1 << uint(hole)
			}
			if stream.kind == compactStreamDate {
				part = 12
			} else {
				part = vccCanonicalIntLen(val)
			}
		case compactStreamDictionary:
			id, decOK := stream.vccDictIDAt(ordinal)
			if !decOK {
				return 0, false
			}
			if hole < vccMaxRefHoles {
				refDict[hole] = id
				refDictMask |= 1 << uint(hole)
			}
			val, entryOK := stream.dictionaryEntry(int(id))
			if !entryOK {
				return 0, false
			}
			part = len(val)
		case compactStreamCrossDelta:
			if len(stream.data) < vccCrossDeltaHdrBytes {
				return 0, false
			}
			refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refIntMask&(1<<uint(refHole)) == 0 {
				return 0, false
			}
			val, isDate, decOK := stream.decodeCrossDeltaAt(ordinal, refInt[refHole])
			if !decOK {
				return 0, false
			}
			if isDate {
				part = 12
			} else {
				part = vccCanonicalIntLen(val)
			}
		case compactStreamCrossFD:
			if len(stream.data) < vccCrossFDHdrBytes {
				return 0, false
			}
			refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
			if refHole >= hole || refHole >= vccMaxRefHoles || refDictMask&(1<<uint(refHole)) == 0 {
				return 0, false
			}
			bID, decOK := stream.crossFDIDAt(ordinal, refDict[refHole])
			if !decOK {
				return 0, false
			}
			val, entryOK := stream.dictionaryEntry(bID)
			if !entryOK {
				return 0, false
			}
			part = len(val)
		default:
			var ok bool
			part, _, ok = stream.projectionValueLen(stream.shapeCoordinate(row, ordinal))
			if !ok {
				return 0, false
			}
		}
		if length > int(^uint(0)>>1)-part {
			return 0, false
		}
		length += part
		streamRaw = streamRaw[stream.encoded:]
	}
	last := binary.LittleEndian.Uint32(ends[holes*4:])
	if last < previous || uint64(last) > uint64(len(static)) {
		return 0, false
	}
	part := int(last - previous)
	if length > int(^uint(0)>>1)-part {
		return 0, false
	}
	return length + part, true
}

// appendStreamHoleVCC1 decodes one hole stream while maintaining the stack-local
// reference caches for any subsequent compactStreamCrossDelta or compactStreamCrossFD
// hole in the same shape.
func appendStreamHoleVCC1(
	dst []byte,
	stream compactStreamView,
	hole, coord int,
	hasVCC1 bool,
	refInt *[vccMaxRefHoles]int64,
	refDict *[vccMaxRefHoles]uint32,
	refIntMask, refDictMask *uint16,
) ([]byte, bool) {
	switch stream.kind {
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamDate:
		if hasVCC1 && hole < vccMaxRefHoles {
			val, ok := stream.vccIntAt(coord)
			if !ok {
				return dst, false
			}
			refInt[hole] = val
			*refIntMask |= 1 << uint(hole)
			if stream.kind == compactStreamDate {
				return appendCompactDate(dst, int32(val)), true
			}
			return AppendCanonicalInt(dst, val), true
		}
		return stream.appendValue(dst, coord)
	case compactStreamDictionary:
		if stream.dictCount == 1 && stream.width == 0 {
			if hasVCC1 && hole < vccMaxRefHoles {
				refDict[hole] = 0
				*refDictMask |= 1 << uint(hole)
			}
			return append(dst, stream.dictData...), true
		}
		if hasVCC1 && hole < vccMaxRefHoles {
			id, ok := stream.vccDictIDAt(coord)
			if !ok {
				return dst, false
			}
			refDict[hole] = id
			*refDictMask |= 1 << uint(hole)
			val, entryOK := stream.dictionaryEntry(int(id))
			if !entryOK {
				return dst, false
			}
			return append(dst, val...), true
		}
		return stream.appendValue(dst, coord)
	case compactStreamCrossDelta:
		if !hasVCC1 || len(stream.data) < vccCrossDeltaHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles || *refIntMask&(1<<uint(refHole)) == 0 {
			return dst, false
		}
		return stream.appendCrossDeltaAt(dst, coord, refInt[refHole])
	case compactStreamCrossFD:
		if !hasVCC1 || len(stream.data) < vccCrossFDHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles || *refDictMask&(1<<uint(refHole)) == 0 {
			return dst, false
		}
		return stream.appendCrossFDAt(dst, coord, refDict[refHole])
	default:
		return stream.appendValue(dst, coord)
	}
}

// appendStreamHoleWithOldRefs decodes row from oldStream using pre-opened
// oldRefs for any CrossDelta/CrossFD reference.
func appendStreamHoleWithOldRefs(
	dst []byte,
	oldStream compactStreamView,
	hole, coord int,
	oldRefs *[vccMaxRefHoles]compactStreamView,
) ([]byte, bool) {
	return appendStreamHoleWithCoords(dst, oldStream, hole, coord, coord, oldRefs)
}

func appendStreamHoleWithCoords(
	dst []byte,
	oldStream compactStreamView,
	hole, rank, ord int,
	oldRefs *[vccMaxRefHoles]compactStreamView,
) ([]byte, bool) {
	coord := oldStream.shapeCoordinate(rank, ord)
	switch oldStream.kind {
	case compactStreamCrossDelta:
		if len(oldStream.data) < vccCrossDeltaHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(oldStream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles {
			return dst, false
		}
		refCoord := oldRefs[refHole].shapeCoordinate(rank, ord)
		refVal, ok := oldRefs[refHole].vccIntAt(refCoord)
		if !ok {
			return dst, false
		}
		return oldStream.appendCrossDeltaAt(dst, coord, refVal)
	case compactStreamCrossFD:
		if len(oldStream.data) < vccCrossFDHdrBytes {
			return dst, false
		}
		refHole := int(binary.LittleEndian.Uint16(oldStream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles {
			return dst, false
		}
		refCoord := oldRefs[refHole].shapeCoordinate(rank, ord)
		refID, ok := oldRefs[refHole].vccDictIDAt(refCoord)
		if !ok {
			return dst, false
		}
		return oldStream.appendCrossFDAt(dst, coord, refID)
	default:
		return oldStream.appendValue(dst, coord)
	}
}

func decodeVCC1PointCell(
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
	out, ok := appendStreamHoleWithCoords(*valueBuf, stream, hole, rank, ord, vccRefs)
	if !ok {
		return CompactPointValue{}, false
	}
	*valueBuf = out
	return parseCompactPointScalar(out[start:], keepRaw)
}
