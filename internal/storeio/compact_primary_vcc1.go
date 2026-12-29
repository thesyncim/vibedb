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
	var refIntMask, refDictMask uint16
	static, ends, streamRaw, previous := entry.template.static, entry.template.ends, entry.streamRaw, uint32(0)
	for hole := range holes {
		end := binary.LittleEndian.Uint32(ends[hole*4:])
		dst = append(dst, static[previous:end]...)
		previous = end
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return dst[:start], false
		}
		var ok bool
		dst, ok = appendStreamHoleVCC1(
			dst, stream, hole, stream.shapeCoordinate(row, ordinal),
			true, &refInt, &refDict, &refIntMask, &refDictMask,
		)
		if !ok {
			return dst[:start], false
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	return append(dst, static[previous:]...), true
}

func vcc1HoleLength(
	stream compactStreamView,
	hole, row, ordinal int,
	refInt *[vccMaxRefHoles]int64,
	refDict *[vccMaxRefHoles]uint32,
	refIntMask, refDictMask *uint16,
) (int, bool) {
	switch stream.kind {
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamDate:
		val, decOK := stream.vccIntAt(ordinal)
		if !decOK {
			return 0, false
		}
		if hole < vccMaxRefHoles {
			refInt[hole] = val
			*refIntMask |= 1 << uint(hole)
		}
		if stream.kind == compactStreamDate {
			return 12, true
		}
		return vccCanonicalIntLen(val), true
	case compactStreamDictionary:
		id, decOK := stream.vccDictIDAt(ordinal)
		if !decOK {
			return 0, false
		}
		if hole < vccMaxRefHoles {
			refDict[hole] = id
			*refDictMask |= 1 << uint(hole)
		}
		val, entryOK := stream.dictionaryEntry(int(id))
		return len(val), entryOK
	case compactStreamCrossDelta:
		if len(stream.data) < vccCrossDeltaHdrBytes {
			return 0, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles || *refIntMask&(1<<uint(refHole)) == 0 {
			return 0, false
		}
		val, isDate, decOK := stream.decodeCrossDeltaAt(ordinal, refInt[refHole])
		if !decOK {
			return 0, false
		}
		if isDate {
			return 12, true
		}
		return vccCanonicalIntLen(val), true
	case compactStreamCrossFD:
		if len(stream.data) < vccCrossFDHdrBytes {
			return 0, false
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole >= hole || refHole >= vccMaxRefHoles || *refDictMask&(1<<uint(refHole)) == 0 {
			return 0, false
		}
		bID, decOK := stream.crossFDIDAt(ordinal, refDict[refHole])
		if !decOK {
			return 0, false
		}
		val, entryOK := stream.dictionaryEntry(bID)
		return len(val), entryOK
	default:
		part, _, ok := stream.projectionValueLen(stream.shapeCoordinate(row, ordinal))
		return part, ok
	}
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
