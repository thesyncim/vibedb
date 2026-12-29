package storeio

import (
	"encoding/binary"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/compactstream"
)

func toCPTemplateView(t compactPrimaryTemplateView) compactprimary.TemplateView {
	return compactprimary.TemplateView{
		Raw:    t.raw,
		Holes:  t.holes,
		Ends:   t.ends,
		Static: t.static,
	}
}

func toCPShapeView(entry compactPrimaryShapeView, dict *TableDict) compactprimary.ShapeView {
	return compactprimary.ShapeView{
		Rows:      entry.rows,
		Template:  toCPTemplateView(entry.template),
		StreamRaw: entry.streamRaw,
		Dict:      dict.rawTableDict(),
	}
}

func toCPRefs(oldRefs *[vccMaxRefHoles]compactStreamView) *[compactstream.VCCMaxRefHoles]compactstream.View {
	var conv [compactstream.VCCMaxRefHoles]compactstream.View
	for i := range oldRefs {
		conv[i] = oldRefs[i].toCodec()
	}
	return &conv
}

func fromCPPointValue(pv compactprimary.PointValue) CompactPointValue {
	kind := CompactPointMissing
	if pv.Kind <= compactprimary.PointRaw {
		kind = CompactPointKind(pv.Kind) + 1
	}
	return CompactPointValue{Kind: kind, BoolVal: pv.BoolVal, IntVal: pv.IntVal, Text: pv.Text, Raw: pv.Raw}
}

func (v *CompactPrimaryStripeView) appendValueOrdinalVCC1(
	dst []byte,
	entry compactPrimaryShapeView,
	row, ordinal int,
) ([]byte, bool) {
	return compactprimary.AppendValueOrdinalVCC1(dst, toCPShapeView(entry, v.dict), row, ordinal)
}

func vcc1HoleLength(
	stream compactStreamView,
	hole, row, ordinal int,
	refInt *[vccMaxRefHoles]int64,
	refDict *[vccMaxRefHoles]uint32,
	refIntMask, refDictMask *uint16,
) (int, bool) {
	return compactprimary.VCC1HoleLength(
		stream.toCodec(), hole, row, ordinal, refInt, refDict, refIntMask, refDictMask,
	)
}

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

func appendStreamHoleWithOldRefs(
	dst []byte,
	oldStream compactStreamView,
	hole, coord int,
	oldRefs *[vccMaxRefHoles]compactStreamView,
) ([]byte, bool) {
	return compactprimary.AppendStreamHoleWithOldRefs(dst, oldStream.toCodec(), hole, coord, toCPRefs(oldRefs))
}

func appendStreamHoleWithCoords(
	dst []byte,
	oldStream compactStreamView,
	hole, rank, ord int,
	oldRefs *[vccMaxRefHoles]compactStreamView,
) ([]byte, bool) {
	return compactprimary.AppendStreamHoleWithCoords(dst, oldStream.toCodec(), hole, rank, ord, toCPRefs(oldRefs))
}

func decodeVCC1PointCell(
	stream compactStreamView,
	hole, rank, ord int,
	vccRefs *[vccMaxRefHoles]compactStreamView,
	valueBuf *[]byte,
	keepRaw bool,
) (CompactPointValue, bool) {
	pv, ok := compactprimary.DecodeVCC1PointCell(stream.toCodec(), hole, rank, ord, toCPRefs(vccRefs), valueBuf, keepRaw)
	return fromCPPointValue(pv), ok
}
