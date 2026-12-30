package storeio

import "github.com/thesyncim/vibecodec/compactprimary"

func scanBlitSmall(dst, src []byte) int {
	return compactprimary.ScanBlitSmall(dst, src)
}

func scanBlitLarge(dst, src []byte) int {
	return compactprimary.ScanBlitLarge(dst, src)
}

func scanBlitBytes(dst, src []byte) int {
	return compactprimary.ScanBlitBytes(dst, src)
}

func scanWriteFixedUint8(dst []byte, v uint32) {
	compactprimary.ScanWriteFixedUint8(dst, v)
}

func scanWriteCanonicalUint6(dst []byte, v uint64) int {
	return compactprimary.ScanWriteCanonicalUint6(dst, v)
}

func scanWriteCanonicalInt(dst []byte, v int64) int {
	return compactprimary.ScanWriteCanonicalInt(dst, v)
}

func scanWriteCompactDate12(dst []byte, ordinal int32) {
	compactprimary.ScanWriteCompactDate12(dst, ordinal)
}

func scanReadBitsAt(data []byte, bitPos, width int) (uint64, bool) {
	return compactprimary.ScanReadBitsAt(data, bitPos, width)
}

func scanCopyFast(dst, src []byte) int {
	return compactprimary.ScanBlitSmall(dst, src)
}

func (d *CompactPrimaryScanDecoder) appendFastRow(
	dst []byte,
	meta *compactPrimaryScanShape,
	maxRow uint32,
	shape, row, ordinal int,
) ([]byte, bool) {
	if row < 0 || row >= int(d.leafRows) || ordinal < 0 || ordinal >= int(d.shapeRows[shape]) {
		return dst, false
	}
	start := len(dst)
	need := int(maxRow)
	if cap(dst)-start < need {
		grown := make([]byte, start, max(cap(dst)*2, start+need))
		copy(grown, dst[:start])
		dst = grown
	}
	out := dst[:start+need]
	pos := start
	holes := int(meta.holes)
	ops := d.holeOps[meta.first : int(meta.first)+holes]
	static := meta.static
	dateLimit := int32(compactDaysBeforeYear(10_000))
	frags := d.fragments[:]
	fragsLen := len(frags)
	outLen := len(out)
	dict := d.dictionary[:]
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case scanHoleDictFrag16, scanHoleDictFrag32, scanHoleDictFrag:
			rawID, ok := scanReadBitsWord(op.data, ordinal, int(op.width), op.mask)
			if !ok || rawID >= uint64(op.dCount) {
				return out[:start], false
			}
			dictAt := int(op.dFirst) + int(rawID)
			fs, fe := int(dict[dictAt]), int(dict[dictAt+1])
			fragLen := fe - fs
			switch {
			case op.kind == scanHoleDictFrag16 && fs+16 <= fragsLen && pos+16 <= outLen:
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
				pos += fragLen
			case op.kind == scanHoleDictFrag32 && fs+32 <= fragsLen && pos+32 <= outLen:
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
				pos += fragLen
			case op.kind == scanHoleDictFrag && fragLen <= 128 && fs+fragLen <= fragsLen:
				pos += scanBlitLarge(out[pos:], frags[fs:fe])
			default:
				pos += scanCopyFast(out[pos:], frags[fs:fe])
			}
		case scanHoleRankAffine:
			value := op.base + op.step*int64(row)
			if value < 0 {
				return out[:start], false
			}
			if len(op.data) != 0 {
				pos += scanCopyFast(out[pos:], op.data)
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			var ok bool
			if pos, ok = scanAppendPaddedUint(out, pos, value, op.pad, op.width); !ok {
				return out[:start], false
			}
			pos = appendExtSuffix(out, pos, op.suffix)
		case scanHoleFOR:
			offset, ok := scanReadBitsWord(op.data, ordinal, int(op.width), op.mask)
			if !ok {
				return out[:start], false
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			pos += writeCanonicalIntFast(out[pos:], op.base+int64(offset))
		case scanHoleDate:
			offset, ok := scanReadBitsWord(op.data, ordinal, int(op.width), op.mask)
			if !ok {
				return out[:start], false
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			out, pos = appendFastDate(out, pos, int32(op.base)+int32(offset), dateLimit)
		default:
			return out[:start], false
		}
	}
	tailStart := uint32(0)
	if holes != 0 {
		tailStart = meta.ends[holes-1]
	}
	pos += scanCopyFast(out[pos:], static[tailStart:meta.ends[holes]])
	return out[:pos], true
}
