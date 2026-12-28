package query

import (
	"encoding/binary"

	"github.com/thesyncim/vibejson/x/byteview"
)

func appendSlabScalar(dst []byte, s scalar) []byte {
	tag := byte(s.kind)
	switch s.kind {
	case kindNull:
		if s.raw != nil {
			tag |= slabFlagA
		}
		return append(dst, tag)
	case kindBool:
		if s.bval {
			tag |= slabFlagA
		}
		return append(dst, tag)
	case kindNumber:
		if s.isInt {
			tag |= slabFlagA
			if len(s.num) == 0 && len(s.raw) == 0 {
				return binary.AppendVarint(append(dst, tag), s.ival)
			}
		}
		if len(s.num) > 0 {
			tag |= slabFlagB
		}
		if len(s.raw) > 0 {
			if equalBytes(s.raw, s.num) {
				tag |= slabFlagD
			} else {
				tag |= slabFlagC
			}
		}
		dst = append(dst, tag)
		if tag&slabFlagA != 0 {
			dst = binary.AppendVarint(dst, s.ival)
		}
		if tag&slabFlagB != 0 {
			dst = binary.AppendUvarint(dst, uint64(len(s.num)))
			dst = append(dst, s.num...)
		}
		if tag&slabFlagC != 0 {
			dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
			dst = append(dst, s.raw...)
		}
		return dst
	case kindString:
		if len(s.raw) == len(s.sval)+2 && s.raw[0] == '"' && s.raw[len(s.raw)-1] == '"' &&
			byteview.String(s.raw[1:len(s.raw)-1]) == s.sval {
			tag |= slabFlagA
			dst = append(dst, tag)
			dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
			return append(dst, s.raw...)
		}
		if len(s.raw) > 0 {
			tag |= slabFlagB
		}
		dst = append(dst, tag)
		dst = binary.AppendUvarint(dst, uint64(len(s.sval)))
		dst = append(dst, s.sval...)
		if tag&slabFlagB != 0 {
			dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
			dst = append(dst, s.raw...)
		}
		return dst
	case kindContainer:
		if len(s.sval) > 0 {
			tag |= slabFlagA
		}
		dst = append(dst, tag)
		dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
		dst = append(dst, s.raw...)
		if tag&slabFlagA != 0 {
			dst = binary.AppendUvarint(dst, uint64(len(s.sval)))
			dst = append(dst, s.sval...)
		}
		return dst
	default:
		return append(dst, tag)
	}
}

func decodeSlabScalar(b []byte, pos int) (scalar, int) {
	tag := b[pos]
	pos++
	switch scalarKind(tag & slabKindMask) {
	case kindNull:
		var raw []byte
		if tag&slabFlagA != 0 {
			raw = nullBytes
		}
		return scalar{kind: kindNull, raw: raw}, pos
	case kindBool:
		bval := tag&slabFlagA != 0
		raw := falseBytes
		if bval {
			raw = trueBytes
		}
		return scalar{kind: kindBool, bval: bval, raw: raw}, pos
	case kindNumber:
		s := scalar{kind: kindNumber, isInt: tag&slabFlagA != 0}
		if s.isInt {
			ival, n := binary.Varint(b[pos:])
			s.ival = ival
			pos += n
		}
		if tag&slabFlagB != 0 {
			l, n := binary.Uvarint(b[pos:])
			pos += n
			s.num = b[pos : pos+int(l)]
			pos += int(l)
		}
		if tag&slabFlagD != 0 {
			s.raw = s.num
		} else if tag&slabFlagC != 0 {
			l, n := binary.Uvarint(b[pos:])
			pos += n
			s.raw = b[pos : pos+int(l)]
			pos += int(l)
		}
		return s, pos
	case kindString:
		if tag&slabFlagA != 0 {
			l, n := binary.Uvarint(b[pos:])
			pos += n
			raw := b[pos : pos+int(l)]
			pos += int(l)
			return scalar{kind: kindString, sval: byteview.String(raw[1 : len(raw)-1]), raw: raw}, pos
		}
		l, n := binary.Uvarint(b[pos:])
		pos += n
		sval := byteview.String(b[pos : pos+int(l)])
		pos += int(l)
		var raw []byte
		if tag&slabFlagB != 0 {
			rl, rn := binary.Uvarint(b[pos:])
			pos += rn
			raw = b[pos : pos+int(rl)]
			pos += int(rl)
		}
		return scalar{kind: kindString, sval: sval, raw: raw}, pos
	case kindContainer:
		l, n := binary.Uvarint(b[pos:])
		pos += n
		raw := b[pos : pos+int(l)]
		pos += int(l)
		var sval string
		if tag&slabFlagA != 0 {
			sl, sn := binary.Uvarint(b[pos:])
			pos += sn
			sval = byteview.String(b[pos : pos+int(sl)])
			pos += int(sl)
		}
		return scalar{kind: kindContainer, raw: raw, sval: sval}, pos
	default:
		return scalar{kind: kindNull}, pos
	}
}

func skipSlabBytes(b []byte, pos int) int {
	l, n := binary.Uvarint(b[pos:])
	return pos + n + int(l)
}

func skipSlabNumberTail(b []byte, pos int, tag byte) int {
	if tag&slabFlagB != 0 {
		pos = skipSlabBytes(b, pos)
	}
	if tag&slabFlagC != 0 {
		pos = skipSlabBytes(b, pos)
	}
	return pos
}

func skipSlabScalar(b []byte, pos int) int {
	tag := b[pos]
	pos++
	switch scalarKind(tag & slabKindMask) {
	case kindNull, kindBool:
		return pos
	case kindNumber:
		if tag&slabFlagA != 0 {
			_, n := binary.Varint(b[pos:])
			pos += n
		}
		return skipSlabNumberTail(b, pos, tag)
	case kindString:
		pos = skipSlabBytes(b, pos)
		if tag&slabFlagA == 0 && tag&slabFlagB != 0 {
			pos = skipSlabBytes(b, pos)
		}
		return pos
	case kindContainer:
		pos = skipSlabBytes(b, pos)
		if tag&slabFlagA != 0 {
			pos = skipSlabBytes(b, pos)
		}
		return pos
	default:
		return pos
	}
}

func readSlabStringView(b []byte, pos int, tag byte) (string, int) {
	if tag&slabFlagA != 0 {
		l, n := binary.Uvarint(b[pos:])
		pos += n
		raw := b[pos : pos+int(l)]
		return byteview.String(raw[1 : len(raw)-1]), pos + int(l)
	}
	l, n := binary.Uvarint(b[pos:])
	pos += n
	sval := byteview.String(b[pos : pos+int(l)])
	pos += int(l)
	if tag&slabFlagB != 0 {
		pos = skipSlabBytes(b, pos)
	}
	return sval, pos
}

func compareSlabScalar(ab []byte, ap int, bb []byte, bp int, dir Direction) (int, int, int) {
	atag, btag := ab[ap], bb[bp]
	ak, bk := scalarKind(atag&slabKindMask), scalarKind(btag&slabKindMask)
	if ak == kindNull || bk == kindNull {
		c := compareOrderedNulls(ak == kindNull, bk == kindNull, dir)
		if c != 0 {
			return c, 0, 0
		}
		return 0, ap + 1, bp + 1
	}
	if ak != bk {
		c := -1
		if ak > bk {
			c = 1
		}
		if dir.descending() {
			c = -c
		}
		return c, 0, 0
	}
	switch ak {
	case kindBool:
		av, bv := atag&slabFlagA != 0, btag&slabFlagA != 0
		if av == bv {
			return 0, ap + 1, bp + 1
		}
		c := -1
		if av {
			c = 1
		}
		if dir.descending() {
			c = -c
		}
		return c, 0, 0
	case kindNumber:
		if atag&slabFlagA != 0 && btag&slabFlagA != 0 {
			ai, an := binary.Varint(ab[ap+1:])
			bi, bn := binary.Varint(bb[bp+1:])
			if ai != bi {
				c := -1
				if ai > bi {
					c = 1
				}
				if dir.descending() {
					c = -c
				}
				return c, 0, 0
			}
			return 0, skipSlabNumberTail(ab, ap+1+an, atag), skipSlabNumberTail(bb, bp+1+bn, btag)
		}
		as, ap2 := decodeSlabScalar(ab, ap)
		bs, bp2 := decodeSlabScalar(bb, bp)
		return compareOrderedScalar(as, bs, dir), ap2, bp2
	case kindString:
		as, ap2 := readSlabStringView(ab, ap+1, atag)
		bs, bp2 := readSlabStringView(bb, bp+1, btag)
		if as == bs {
			return 0, ap2, bp2
		}
		c := -1
		if as > bs {
			c = 1
		}
		if dir.descending() {
			c = -c
		}
		return c, 0, 0
	default:
		as, ap2 := decodeSlabScalar(ab, ap)
		bs, bp2 := decodeSlabScalar(bb, bp)
		return compareOrderedScalar(as, bs, dir), ap2, bp2
	}
}
